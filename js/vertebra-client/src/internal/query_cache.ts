import type { ClientCallOptions } from "../client/types";
import { abortError, raceWithAbort } from "./abort";

const PRIVATE_KEY_MARKER = "\0private:";

function compareStrings(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function stringifySortedFlatObject(obj: Record<string, unknown>, keys: string[], hasProtoKey: boolean): string {
  keys.sort();
  const copy: Record<string, unknown> = hasProtoKey ? Object.create(null) : {};
  for (let i = 0; i < keys.length; i += 1) {
    const k = keys[i] ?? "";
    copy[k] = obj[k];
  }
  return JSON.stringify(copy);
}

function stringifyComplexObject(
  target: object,
  obj: Record<string, unknown>,
  keys: string[],
  seen: WeakSet<object> | undefined,
): string {
  const nextSeen = seen ?? new WeakSet<object>();
  nextSeen.add(target);
  try {
    let out = "";
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i] ?? "";
      const v = stringifyCanonical(obj[k], nextSeen);
      if (v === undefined) continue;
      if (out.length > 0) out += ",";
      out += `${JSON.stringify(k)}:${v}`;
    }
    return `{${out}}`;
  } finally {
    nextSeen.delete(target);
  }
}

function stringifyPlainObject(target: object, seen: WeakSet<object> | undefined): string {
  const obj = target as Record<string, unknown>;
  const keys = Object.keys(obj);
  const len = keys.length;
  if (len === 0) return "{}";
  let sorted = true;
  let hasComplex = false;
  let hasProtoKey = false;
  for (let i = 0; i < len; i += 1) {
    const k = keys[i] ?? "";
    if (i > 0 && (keys[i - 1] ?? "") > k) sorted = false;
    if (k === "__proto__") hasProtoKey = true;
    const v = obj[k];
    if (v !== null && typeof v === "object") hasComplex = true;
    else if (k === "toJSON" && typeof v === "function") hasComplex = true;
  }
  if (!hasComplex) {
    return sorted ? JSON.stringify(obj) : stringifySortedFlatObject(obj, keys, hasProtoKey);
  }
  if (!sorted) keys.sort();
  return stringifyComplexObject(target, obj, keys, seen);
}

function stringifyArray(target: unknown[], nextSeen: WeakSet<object>): string {
  const len = target.length;
  if (len === 0) return "[]";
  const parts = new Array<string>(len);
  for (let i = 0; i < len; i += 1) {
    const s = stringifyCanonical(target[i], nextSeen);
    parts[i] = s === undefined ? "null" : s;
  }
  return `[${parts.join(",")}]`;
}

function stringifySet(target: Set<unknown>, nextSeen: WeakSet<object>): string {
  if (target.size === 0) return "[]";
  const parts: string[] = [];
  let hasUndefined = false;
  for (const item of target) {
    const s = stringifyCanonical(item, nextSeen);
    if (s === undefined) {
      hasUndefined = true;
      parts.push("");
    } else {
      parts.push(s);
    }
  }
  if (parts.length > 1) parts.sort(compareStrings);
  if (hasUndefined) {
    for (let i = 0; i < parts.length; i += 1) {
      if (parts[i] === "") parts[i] = "null";
    }
  }
  return `[${parts.join(",")}]`;
}

function stringifyMap(target: Map<unknown, unknown>, nextSeen: WeakSet<object>): string {
  if (target.size === 0) return "{}";
  const entries: [string, string][] = [];
  for (const [k, v] of target.entries()) {
    const keyStr = typeof k === "string" ? k : (stringifyCanonical(k, nextSeen) ?? String(k));
    const valStr = stringifyCanonical(v, nextSeen);
    if (valStr !== undefined) entries.push([keyStr, valStr]);
  }
  if (entries.length === 0) return "{}";
  if (entries.length > 1) entries.sort(([a], [b]) => compareStrings(a, b));
  const parts: string[] = [];
  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i];
    const next = entries[i + 1];
    if (entry && next?.[0] !== entry[0]) {
      parts.push(`${JSON.stringify(entry[0])}:${entry[1]}`);
    }
  }
  return `{${parts.join(",")}}`;
}

function stringifyCanonical(value: unknown, seen?: WeakSet<object>): string | undefined {
  if (value === null) return "null";
  const kind = typeof value;
  if (kind === "string") return JSON.stringify(value);
  if (kind === "number") return Number.isFinite(value) ? String(value) : "null";
  if (kind === "boolean") return value ? "true" : "false";
  if (kind === "undefined" || kind === "function" || kind === "symbol") return undefined;
  if (kind !== "object") return JSON.stringify(value);

  const target = value as object;
  if (seen?.has(target)) return '"[Circular]"';
  const proto: unknown = Object.getPrototypeOf(target);
  if (proto === Object.prototype || proto === null) {
    return stringifyPlainObject(target, seen);
  }
  if (target instanceof Date) return JSON.stringify(target.toJSON());

  const nextSeen = seen ?? new WeakSet<object>();
  nextSeen.add(target);
  try {
    if (Array.isArray(target)) return stringifyArray(target, nextSeen);
    if (target instanceof Set) return stringifySet(target, nextSeen);
    if (target instanceof Map) return stringifyMap(target, nextSeen);
    return stringifyPlainObject(target, nextSeen);
  } finally {
    nextSeen.delete(target);
  }
}

function hasOwnEntries(record: Record<string, unknown>): boolean {
  for (const key in record) {
    if (Object.hasOwn(record, key)) return true;
  }
  return false;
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

function buildStringMatcher(filter: string): (key: string) => boolean {
  const pathOnly = filter.startsWith("/");
  const isGlob = filter.includes("*");
  return (key: string): boolean => {
    const publicKey = stripPrivateSuffix(key);
    let candidate = publicKey;
    if (pathOnly) {
      const colonIdx = publicKey.indexOf(":");
      candidate = colonIdx >= 0 ? publicKey.slice(colonIdx + 1) : publicKey;
    }
    return isGlob ? matchGlob(filter, candidate) : candidate.startsWith(filter);
  };
}

function raceConsumerAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) {
    return Promise.reject(abortError(signal.reason));
  }
  return raceWithAbort(promise, signal).catch((err: unknown) => {
    if (signal.aborted) {
      throw abortError(signal.reason);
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
  cleanup: (() => void) | Set<() => void> | null;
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
    const inputKey = input !== undefined ? stringifyCanonical(input) : "";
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
    const hasHeaders = options?.headers !== undefined && hasOwnEntries(options.headers);
    const requireBearer = options?.requireBearer === true;
    if (!hasHeaders && !requireBearer) {
      return base;
    }
    const headersPart = hasHeaders ? stringifyCanonical(options.headers) : undefined;
    let scope = "";
    if (headersPart !== undefined) {
      scope = `"headers":${headersPart}`;
    }
    if (requireBearer) {
      if (scope.length > 0) scope += ",";
      scope += '"requireBearer":true';
    }
    return `${base}${PRIVATE_KEY_MARKER}{${scope}}`;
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

  /**
   * Get a cache entry if it exists and is not stale.
   * Values of `staleTime <= 0` keep entries epoch-stable until invalidated.
   */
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

  /**
   * Get or create a pending promise for a cache key.
   * Values of `staleTime <= 0` keep settled entries epoch-stable until invalidated.
   */
  getOrCreate<TData = unknown>(
    key: string,
    staleTime: number,
    fetcher: (signal?: AbortSignal) => Promise<TData>,
    options?: GetOrCreateOptions,
  ): Promise<TData> {
    const consumerSignal = options?.signal;
    if (consumerSignal?.aborted) {
      return Promise.reject(abortError(consumerSignal.reason));
    }

    const activeEpoch = this.getEpoch(key);
    const entry = this.entries.get(key);
    const retainError = options?.retainError ?? this.retainError;

    if (entry?.settledPromise && entry.epoch === activeEpoch) {
      if (staleTime <= 0 || Date.now() - entry.timestamp < staleTime) {
        this.touchEntry(key, entry);
        return entry.settledPromise as Promise<TData>;
      }
    }

    if (entry?.settledError && entry.epoch === activeEpoch) {
      const errorTs = entry.errorTimestamp ?? entry.timestamp;
      if (staleTime <= 0 || Date.now() - errorTs < staleTime) {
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
      cleanup: null,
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
    this.invalidateMatchedKey(key);
    this.notifyListeners(this.listeners);
    this.notifySubscribers(key);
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
    if (this.activeInFlight.size > 0) {
      for (const tracked of [...this.activeInFlight.values()]) {
        this.abortInFlight(tracked);
      }
    }
    this.entries.clear();
    this.epochs.clear();
    this.keyVersions.clear();
    this.baseEpoch += 1;
    this._globalInvalidateVersion = this._version;
    this.notifyListeners(this.listeners);
    if (this.keyListeners.size > 0) {
      for (const key of [...this.keyListeners.keys()]) {
        this.notifySubscribers(key);
      }
    }
  }

  private collectMatchingKeys(filter: QueryFilter): string[] {
    const matching: string[] = [];
    const matcher =
      typeof filter === "function" ? (key: string) => filter(stripPrivateSuffix(key)) : buildStringMatcher(filter);
    for (const key of this.entries.keys()) {
      if (matcher(key)) matching.push(key);
    }
    for (const key of this.epochs.keys()) {
      if (!this.entries.has(key) && matcher(key)) matching.push(key);
    }
    for (const key of this.keyVersions.keys()) {
      if (!this.entries.has(key) && !this.epochs.has(key) && matcher(key)) matching.push(key);
    }
    for (const key of this.keyListeners.keys()) {
      if (!this.entries.has(key) && !this.epochs.has(key) && !this.keyVersions.has(key) && matcher(key)) {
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
    let fallbackKey: string | undefined;
    for (const candidate of this.entries.keys()) {
      if (candidate === excludeKey) {
        continue;
      }
      if (!this.keyListeners.has(candidate)) {
        this.evictKey(candidate, true);
        return;
      }
      fallbackKey ??= candidate;
    }
    if (fallbackKey !== undefined) {
      this.evictKey(fallbackKey, false);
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

  private removeCleanup(tracked: InFlightRequest, detach: () => void): void {
    if (tracked.cleanup === detach) {
      tracked.cleanup = null;
    } else if (tracked.cleanup instanceof Set) {
      tracked.cleanup.delete(detach);
    }
  }

  private attachSignalledConsumer(tracked: InFlightRequest, signal: AbortSignal): void {
    tracked.signalledConsumers += 1;
    let released = false;
    const onAbort = () => {
      if (released) return;
      released = true;
      this.removeCleanup(tracked, detach);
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
      this.removeCleanup(tracked, detach);
    };
    if (tracked.cleanup === null) {
      tracked.cleanup = detach;
    } else if (typeof tracked.cleanup === "function") {
      tracked.cleanup = new Set([tracked.cleanup, detach]);
    } else {
      tracked.cleanup.add(detach);
    }
    signal.addEventListener("abort", onAbort, { once: true });
  }

  private cleanupInFlight(tracked: InFlightRequest): void {
    if (this.activeInFlight.get(tracked.key) === tracked) {
      this.activeInFlight.delete(tracked.key);
    }
    const cleanup = tracked.cleanup;
    tracked.cleanup = null;
    if (typeof cleanup === "function") {
      cleanup();
    } else if (cleanup !== null) {
      for (const detach of cleanup) {
        detach();
      }
    }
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
    let excess = map.size - this.maxEntries;
    if (excess <= 0) return;
    let fallbacks: string[] | null = null;
    for (const candidate of map.keys()) {
      if (candidate === excludeKey || this.keyListeners.has(candidate)) continue;
      if (!this.entries.has(candidate)) {
        map.delete(candidate);
        excess -= 1;
        if (excess === 0) return;
      } else if ((fallbacks?.length ?? 0) < excess) {
        fallbacks ??= [];
        fallbacks.push(candidate);
      }
    }
    if (fallbacks === null) return;
    for (let i = 0; i < fallbacks.length && excess > 0; i += 1) {
      const candidate = fallbacks[i];
      if (candidate !== undefined && map.delete(candidate)) {
        excess -= 1;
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
    const size = listeners.size;
    if (size === 0) return;
    if (size === 1) {
      listeners.values().next().value?.();
      return;
    }
    for (const listener of [...listeners]) listener();
  }
}

export function createQueryCache(options?: QueryCacheOptions): QueryCache {
  return new QueryCache(options);
}
