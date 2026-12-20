import type { ClientCallOptions } from "../client/types";
import { raceWithAbort } from "./abort";

const PRIVATE_KEY_MARKER = "\0private:";

function canonicalize(value: unknown, seen?: WeakSet<object>): unknown {
  if (value === null || typeof value !== "object") {
    return value;
  }
  if (value instanceof Date) return value.toJSON();
  const activeSeen = seen ?? new WeakSet<object>();
  if (activeSeen.has(value)) {
    return "[Circular]";
  }
  activeSeen.add(value);
  try {
    if (Array.isArray(value)) {
      return value.map((item) => canonicalize(item, activeSeen));
    }
    if (value instanceof Set) {
      const keyed = Array.from(value, (item) => {
        const canonical = canonicalize(item, activeSeen);
        return [JSON.stringify(canonical) ?? "", canonical] as const;
      });
      keyed.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      return keyed.map(([, item]) => item);
    }
    if (value instanceof Map) {
      const entries: [string, unknown][] = [];
      for (const [k, v] of value.entries()) {
        const keyStr = typeof k === "string" ? k : (JSON.stringify(canonicalize(k, activeSeen)) ?? String(k));
        entries.push([keyStr, canonicalize(v, activeSeen)]);
      }
      entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      const result: Record<string, unknown> = Object.create(null);
      for (const [k, v] of entries) {
        result[k] = v;
      }
      return result;
    }
    const obj = value as Record<string, unknown>;
    const sortedKeys = Object.keys(obj).sort();
    const result: Record<string, unknown> = Object.create(null);
    for (const key of sortedKeys) {
      result[key] = canonicalize(obj[key], activeSeen);
    }
    return result;
  } finally {
    activeSeen.delete(value);
  }
}

function createAbortError(reason?: unknown): Error {
  if (reason instanceof Error && reason.name === "AbortError") {
    return reason;
  }
  if (typeof DOMException !== "undefined") {
    return new DOMException("The operation was aborted", "AbortError");
  }
  const err = new Error("The operation was aborted");
  err.name = "AbortError";
  return err;
}

function matchGlob(pattern: string, text: string): boolean {
  let p = 0;
  let t = 0;
  let starIdx = -1;
  let matchIdx = 0;

  while (t < text.length) {
    if (p < pattern.length && pattern[p] === text[t]) {
      p += 1;
      t += 1;
    } else if (p < pattern.length && pattern[p] === "*") {
      starIdx = p;
      matchIdx = t;
      p += 1;
    } else if (starIdx !== -1) {
      p = starIdx + 1;
      matchIdx += 1;
      t = matchIdx;
    } else {
      return false;
    }
  }

  while (p < pattern.length && pattern[p] === "*") {
    p += 1;
  }
  return p === pattern.length;
}

function stripPrivateSuffix(key: string): string {
  const markerIdx = key.indexOf(PRIVATE_KEY_MARKER);
  return markerIdx >= 0 ? key.slice(0, markerIdx) : key;
}

function matchesStringFilter(filter: string, key: string): boolean {
  const publicKey = stripPrivateSuffix(key);
  let candidate = publicKey;
  if (filter.startsWith("/")) {
    const colonIdx = publicKey.indexOf(":");
    candidate = colonIdx >= 0 ? publicKey.slice(colonIdx + 1) : publicKey;
  }
  if (filter.includes("*")) {
    return matchGlob(filter, candidate);
  }
  return candidate.startsWith(filter);
}

function raceConsumerAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    return Promise.reject(createAbortError(signal.reason));
  }
  return raceWithAbort(promise, signal).catch((err: unknown) => {
    if (signal.aborted) {
      throw createAbortError(signal.reason);
    }
    throw err;
  });
}

export type QueryFilter = string | ((key: string) => boolean);

export interface CacheEntry {
  data: unknown;
  timestamp: number;
  promise?: Promise<unknown> | null;
  settledPromise?: Promise<unknown>;
  settledError?: Promise<unknown>;
  errorTimestamp?: number;
  epoch: number;
  generation: number;
}

export interface QueryCacheOptions {
  maxEntries?: number;
  retainError?: boolean;
}

export interface GetOrCreateOptions {
  signal?: AbortSignal;
  retainError?: boolean;
}

interface InFlightRequest {
  readonly key: string;
  readonly generation: number;
  readonly controller: AbortController;
  readonly cleanups: Set<() => void>;
  signalledConsumers: number;
  unscopedSubscribers: number;
  aborted: boolean;
}

export class QueryCache {
  private entries = new Map<string, CacheEntry>();
  private epochs = new Map<string, number>();
  private baseEpoch = 0;
  private nextGeneration = 0;
  private listeners = new Set<() => void>();
  private _version = 0;
  private _globalInvalidateVersion = 0;
  private readonly keyVersions = new Map<string, number>();
  private readonly keyListeners = new Map<string, Set<() => void>>();
  private readonly activeInFlight = new Map<string, InFlightRequest>();
  private readonly maxEntries: number;
  private readonly retainError: boolean;

  constructor(options?: QueryCacheOptions) {
    const maxEntries = options?.maxEntries ?? 500;
    if (!Number.isInteger(maxEntries) || maxEntries < 1) {
      throw new RangeError("QueryCache maxEntries must be a positive integer");
    }
    this.maxEntries = maxEntries;
    this.retainError = options?.retainError ?? false;
  }

  /** Snapshot for consumers subscribed to one canonical request key. */
  versionOf(key: string): number {
    return Math.max(this._globalInvalidateVersion, this.keyVersions.get(key) ?? 0);
  }

  onKeyChange(key: string, listener: () => void): () => void {
    let listeners = this.keyListeners.get(key);
    if (!listeners) {
      listeners = new Set();
      this.keyListeners.set(key, listeners);
    }
    listeners.add(listener);
    return () => {
      if (listeners.delete(listener) && listeners.size === 0) {
        this.keyListeners.delete(key);
        this.trimMetadataMap(this.epochs);
        this.trimMetadataMap(this.keyVersions);
      }
    };
  }

  get version(): number {
    return this._version;
  }

  private getEpoch(key: string): number {
    return this.baseEpoch + (this.epochs.get(key) ?? 0);
  }

  /** Build a stable cache key from request parameters. */
  static stableKey(method: string, path: string, input: unknown): string {
    const inputKey = input !== undefined ? JSON.stringify(canonicalize(input)) : "";
    return `${method}:${path}:${inputKey}`;
  }

  /** Build a storage key that isolates custom headers and explicit bearer calls in private storage. */
  static requestKey(
    method: string,
    path: string,
    input: unknown,
    options?: Pick<ClientCallOptions, "headers" | "requireBearer">,
  ): string {
    const base = QueryCache.stableKey(method, path, input);
    const hasHeaders = options?.headers !== undefined && Object.keys(options.headers).length > 0;
    const requireBearer = options?.requireBearer === true;
    if (!hasHeaders && !requireBearer) {
      return base;
    }
    const scope = canonicalize({
      headers: hasHeaders ? options.headers : undefined,
      requireBearer: requireBearer || undefined,
    });
    return `${base}${PRIVATE_KEY_MARKER}${JSON.stringify(scope)}`;
  }

  static isPrivateKey(key: string): boolean {
    return key.includes(PRIVATE_KEY_MARKER);
  }

  /** Check whether an active (pending, fulfilled, or error) entry exists for the key in the current epoch. */
  has(key: string): boolean {
    const entry = this.entries.get(key);
    if (!entry) return false;
    return entry.epoch === this.getEpoch(key);
  }

  /** Return fulfilled idle data for a canonical public GET endpoint, or undefined otherwise. */
  publicData(path: string): unknown {
    const key = QueryCache.stableKey("GET", path, undefined);
    const entry = this.entries.get(key);
    if (!entry || entry.promise || entry.settledError || !entry.settledPromise) {
      return undefined;
    }
    if (entry.epoch !== this.getEpoch(key)) {
      return undefined;
    }
    return entry.data;
  }

  /** Get a cache entry if it exists and is not stale. */
  get(key: string, staleTime: number): CacheEntry | undefined {
    const entry = this.entries.get(key);
    if (!entry || entry.settledError || !entry.settledPromise) return undefined;
    if (entry.epoch !== this.getEpoch(key)) {
      return undefined;
    }
    if (staleTime > 0 && Date.now() - entry.timestamp >= staleTime) {
      return undefined;
    }
    this.touchEntry(key, entry);
    return entry;
  }

  /** Identify the current request generation without subscribing to it. */
  pendingPromise(key: string): Promise<unknown> | undefined {
    return this.entries.get(key)?.promise ?? undefined;
  }

  /** Get or create a pending promise for a cache key. */
  getOrCreate<TData = unknown>(
    key: string,
    staleTime: number,
    fetcher: (signal?: AbortSignal) => Promise<TData>,
    options?: GetOrCreateOptions,
  ): Promise<TData> {
    const consumerSignal = options?.signal;
    if (consumerSignal?.aborted) {
      return Promise.reject(createAbortError(consumerSignal.reason));
    }

    const activeEpoch = this.getEpoch(key);
    const entry = this.entries.get(key);
    const retainError = options?.retainError ?? this.retainError;

    if (entry?.settledPromise && entry.epoch === activeEpoch) {
      if (staleTime === 0 || Date.now() - entry.timestamp < staleTime) {
        this.touchEntry(key, entry);
        return entry.settledPromise as Promise<TData>;
      }
    }

    if (entry?.settledError && entry.epoch === activeEpoch) {
      const errorTs = entry.errorTimestamp ?? entry.timestamp;
      if (staleTime === 0 || Date.now() - errorTs < staleTime) {
        this.touchEntry(key, entry);
        return entry.settledError as Promise<TData>;
      }
    }

    const existingInFlight = this.activeInFlight.get(key);
    if (
      entry?.promise &&
      existingInFlight &&
      !existingInFlight.aborted &&
      entry.generation === existingInFlight.generation
    ) {
      const shared = entry.promise as Promise<TData>;
      if (!consumerSignal) {
        existingInFlight.unscopedSubscribers += 1;
        return shared;
      }
      this.attachSignalledConsumer(existingInFlight, consumerSignal);
      return raceConsumerAbort(shared, consumerSignal);
    }

    if (existingInFlight) {
      this.abortInFlight(existingInFlight);
    }

    const generation = ++this.nextGeneration;
    const fetchController = new AbortController();
    const tracked: InFlightRequest = {
      key,
      generation,
      controller: fetchController,
      cleanups: new Set<() => void>(),
      signalledConsumers: 0,
      unscopedSubscribers: 0,
      aborted: false,
    };
    this.activeInFlight.set(key, tracked);

    if (consumerSignal) {
      this.attachSignalledConsumer(tracked, consumerSignal);
    } else {
      tracked.unscopedSubscribers += 1;
    }

    let rawPromise: Promise<TData>;
    try {
      rawPromise = fetcher(fetchController.signal);
    } catch (err: unknown) {
      rawPromise = Promise.reject(err);
    }

    const promise = rawPromise
      .then((data) => {
        this.cleanupInFlight(tracked);
        const current = this.entries.get(key);
        if (
          !tracked.aborted &&
          current &&
          current.generation === generation &&
          current.promise === promise &&
          this.getEpoch(key) === activeEpoch
        ) {
          this.entries.delete(key);
          this.entries.set(key, {
            data,
            timestamp: Date.now(),
            promise: undefined,
            settledPromise: promise,
            settledError: undefined,
            errorTimestamp: undefined,
            epoch: activeEpoch,
            generation,
          });
          this.notifyListeners(this.listeners);
        }
        return data;
      })
      .catch((err: unknown) => {
        this.cleanupInFlight(tracked);
        const current = this.entries.get(key);
        if (current && current.generation === generation && current.promise === promise) {
          current.promise = undefined;
          if (
            retainError &&
            !tracked.aborted &&
            !fetchController.signal.aborted &&
            this.getEpoch(key) === activeEpoch
          ) {
            current.settledPromise = undefined;
            current.settledError = promise;
            current.errorTimestamp = Date.now();
            current.epoch = activeEpoch;
          } else if (!current.settledPromise) {
            this.entries.delete(key);
          }
        }
        throw err;
      });

    promise.catch(() => undefined);

    if (entry) {
      entry.promise = promise;
      entry.generation = generation;
      entry.epoch = activeEpoch;
      this.touchEntry(key, entry);
    } else {
      this.ensureCapacity(key);
      this.entries.set(key, { data: null, timestamp: 0, promise, epoch: activeEpoch, generation });
    }

    return consumerSignal ? raceConsumerAbort(promise, consumerSignal) : promise;
  }

  /** Set a cache entry directly. */
  set(key: string, data: unknown): void {
    const existingInFlight = this.activeInFlight.get(key);
    if (existingInFlight) {
      this.abortInFlight(existingInFlight);
    }
    if (this.entries.has(key)) {
      this.entries.delete(key);
    } else {
      this.ensureCapacity(key);
    }
    this.entries.set(key, {
      data,
      timestamp: Date.now(),
      promise: undefined,
      epoch: this.getEpoch(key),
      generation: ++this.nextGeneration,
      settledPromise: Promise.resolve(data),
    });
    this.notifyKey(key);
  }

  /** Clear all cache entries and abort active work (equivalent to all-key invalidation). */
  clear(): void {
    this.invalidate();
  }

  /** Invalidate a single exact cache key. */
  invalidateKey(key: string): void {
    this._version += 1;
    const inFlight = this.activeInFlight.get(key);
    if (inFlight) {
      this.abortInFlight(inFlight);
    }
    const hadEntry = this.entries.delete(key);
    if (hadEntry || this.keyListeners.has(key) || this.epochs.has(key)) {
      this.setEpoch(key, (this.epochs.get(key) ?? 0) + 1);
    }
    this.setKeyVersion(key, this._version);
    this.notify([key]);
  }

  /** Invalidate cache entries matching an optional prefix, glob, or predicate filter. */
  invalidate(filter?: QueryFilter): void {
    if (filter === undefined || filter === "") {
      this.invalidateAll();
      return;
    }

    const matching = this.collectMatchingKeys(filter);
    if (matching.length === 0) {
      return;
    }

    this._version += 1;
    for (const key of matching) {
      this.invalidateMatchedKey(key);
    }
    this.notify(matching);
  }

  private invalidateAll(): void {
    this._version += 1;
    for (const tracked of [...this.activeInFlight.values()]) {
      this.abortInFlight(tracked);
    }
    this.entries.clear();
    this.epochs.clear();
    this.keyVersions.clear();
    this.baseEpoch += 1;
    this._globalInvalidateVersion = this._version;
    this.notify([...this.keyListeners.keys()]);
  }

  private collectMatchingKeys(filter: QueryFilter): string[] {
    const candidates = new Set<string>();
    for (const keys of [this.entries.keys(), this.epochs.keys(), this.keyVersions.keys(), this.keyListeners.keys()]) {
      for (const key of keys) {
        candidates.add(key);
      }
    }

    const matching: string[] = [];
    const matcher =
      typeof filter === "function"
        ? (key: string) => filter(stripPrivateSuffix(key))
        : (key: string) => matchesStringFilter(filter, key);
    for (const key of candidates) {
      if (matcher(key)) {
        matching.push(key);
      }
    }
    return matching;
  }

  private invalidateMatchedKey(key: string): void {
    const inFlight = this.activeInFlight.get(key);
    if (inFlight) {
      this.abortInFlight(inFlight);
    }
    const hadEntry = this.entries.delete(key);
    if (hadEntry || this.keyListeners.has(key) || this.epochs.has(key)) {
      this.setEpoch(key, (this.epochs.get(key) ?? 0) + 1);
    }
    this.setKeyVersion(key, this._version);
  }

  /** Subscribe to cache changes. Returns unsubscribe function. */
  onChange(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  private touchEntry(key: string, entry: CacheEntry): void {
    if (this.entries.size === 1) return;
    this.entries.delete(key);
    this.entries.set(key, entry);
  }

  private ensureCapacity(incomingKey: string): void {
    while (this.entries.size >= this.maxEntries) {
      const before = this.entries.size;
      this.evictOne(incomingKey);
      if (this.entries.size >= before) break;
    }
  }

  private evictOne(excludeKey?: string): void {
    const maxProbes = this.entries.size;
    let fallbackKey: string | undefined;
    for (let i = 0; i < maxProbes; i += 1) {
      const first = this.entries.entries().next();
      if (first.done) return;
      const [candidate, entry] = first.value;
      if (candidate === excludeKey) {
        this.touchEntry(candidate, entry);
        continue;
      }
      if (!this.keyListeners.has(candidate)) {
        this.evictKey(candidate, true);
        return;
      }
      fallbackKey ??= candidate;
      this.touchEntry(candidate, entry);
    }
    if (fallbackKey !== undefined) {
      this.evictKey(fallbackKey, !this.keyListeners.has(fallbackKey));
    }
  }

  private evictKey(key: string, deleteVersion: boolean): void {
    const inFlight = this.activeInFlight.get(key);
    if (inFlight) {
      this.abortInFlight(inFlight);
    }
    this.entries.delete(key);
    this.epochs.delete(key);
    if (deleteVersion) {
      this.keyVersions.delete(key);
    }
  }

  private attachSignalledConsumer(tracked: InFlightRequest, signal: AbortSignal): void {
    tracked.signalledConsumers += 1;
    let released = false;
    const onAbort = () => {
      if (released) return;
      released = true;
      tracked.cleanups.delete(detach);
      tracked.signalledConsumers -= 1;
      if (tracked.signalledConsumers === 0 && tracked.unscopedSubscribers === 0) {
        this.abortInFlight(tracked, signal.reason);
        const current = this.entries.get(tracked.key);
        if (current && current.generation === tracked.generation) {
          current.promise = undefined;
          if (!current.settledPromise) {
            this.entries.delete(tracked.key);
          }
        }
      }
    };
    const detach = () => {
      if (released) return;
      released = true;
      signal.removeEventListener("abort", onAbort);
      tracked.cleanups.delete(detach);
    };
    tracked.cleanups.add(detach);
    signal.addEventListener("abort", onAbort, { once: true });
  }

  private cleanupInFlight(tracked: InFlightRequest): void {
    if (this.activeInFlight.get(tracked.key) === tracked) {
      this.activeInFlight.delete(tracked.key);
    }
    for (const detach of [...tracked.cleanups]) {
      detach();
    }
    tracked.cleanups.clear();
  }

  private abortInFlight(tracked: InFlightRequest, reason?: unknown): void {
    if (tracked.aborted) return;
    tracked.aborted = true;
    this.cleanupInFlight(tracked);
    tracked.controller.abort(reason);
  }

  private setEpoch(key: string, epoch: number): void {
    this.epochs.delete(key);
    this.epochs.set(key, epoch);
    this.trimMetadataMap(this.epochs, key);
  }

  private setKeyVersion(key: string, version: number): void {
    this.keyVersions.delete(key);
    this.keyVersions.set(key, version);
    this.trimMetadataMap(this.keyVersions, key);
  }

  private trimMetadataMap(map: Map<string, number>, excludeKey?: string): void {
    if (map.size <= this.maxEntries) return;
    for (const candidate of map.keys()) {
      if (map.size <= this.maxEntries) return;
      if (candidate === excludeKey) continue;
      if (!this.entries.has(candidate) && !this.keyListeners.has(candidate)) {
        map.delete(candidate);
      }
    }
    if (map.size <= this.maxEntries) return;
    for (const candidate of map.keys()) {
      if (map.size <= this.maxEntries) return;
      if (candidate === excludeKey) continue;
      if (!this.keyListeners.has(candidate)) {
        map.delete(candidate);
      }
    }
  }

  private notifyKey(key: string): void {
    this._version += 1;
    this.setKeyVersion(key, this._version);
    this.notifyListeners(this.listeners);
    this.notifySubscribers(key);
  }

  private notify(keys: Iterable<string>): void {
    this.notifyListeners(this.listeners);
    for (const key of keys) this.notifySubscribers(key);
  }

  private notifySubscribers(key: string): void {
    const listeners = this.keyListeners.get(key);
    if (listeners) this.notifyListeners(listeners);
  }

  private notifyListeners(listeners: Set<() => void>): void {
    if (!listeners.size) return;
    for (const listener of [...listeners]) listener();
  }
}

export function createQueryCache(options?: QueryCacheOptions): QueryCache {
  return new QueryCache(options);
}
