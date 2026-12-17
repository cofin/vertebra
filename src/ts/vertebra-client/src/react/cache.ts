/**
 * Lightweight query cache for React hooks.
 *
 * Map-based, keyed on `method:path:JSON(input)`. Supports staleTime
 * semantics and pattern-based invalidation.
 */

function canonicalize(value: unknown, seen = new WeakSet<object>()): unknown {
  if (value === null || typeof value !== "object") {
    return value;
  }
  if (value instanceof Date) return value.toJSON();
  if (seen.has(value)) {
    return "[Circular]";
  }
  seen.add(value);
  try {
    if (Array.isArray(value)) {
      return value.map((item) => canonicalize(item, seen));
    }
    if (value instanceof Set) {
      const items = Array.from(value, (item) => canonicalize(item, seen));
      items.sort((a, b) => {
        const sa = JSON.stringify(a) ?? "";
        const sb = JSON.stringify(b) ?? "";
        return sa < sb ? -1 : sa > sb ? 1 : 0;
      });
      return items;
    }
    if (value instanceof Map) {
      const entries: [string, unknown][] = [];
      for (const [k, v] of value.entries()) {
        const keyStr = typeof k === "string" ? k : (JSON.stringify(canonicalize(k, seen)) ?? String(k));
        entries.push([keyStr, canonicalize(v, seen)]);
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
      result[key] = canonicalize(obj[key], seen);
    }
    return result;
  } finally {
    seen.delete(value);
  }
}

export interface CacheEntry {
  data: unknown;
  timestamp: number;
  promise?: Promise<unknown> | null;
  settledPromise?: Promise<unknown>;
  settledError?: Promise<unknown>;
  errorTimestamp?: number;
  epoch: number;
}

export interface QueryCacheOptions {
  maxEntries?: number;
  retainError?: boolean;
}

export interface GetOrCreateOptions {
  signal?: AbortSignal;
  retainError?: boolean;
}

export class QueryCache {
  private entries = new Map<string, CacheEntry>();
  private epochs = new Map<string, number>();
  private baseEpoch = 0;
  private listeners = new Set<() => void>();
  private _version = 0;
  private _globalInvalidateVersion = 0;
  private readonly keyVersions = new Map<string, number>();
  private readonly keyListeners = new Map<string, Set<() => void>>();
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
      if (listeners.delete(listener) && listeners.size === 0) this.keyListeners.delete(key);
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

  /** Get a cache entry if it exists and is not stale. */
  get(key: string, staleTime: number): CacheEntry | undefined {
    const entry = this.entries.get(key);
    if (!entry || entry.settledError) return undefined;
    if (entry.epoch !== this.getEpoch(key)) {
      return undefined;
    }
    if (staleTime > 0 && Date.now() - entry.timestamp >= staleTime) {
      return undefined;
    }
    this.touchEntry(key, entry);
    return entry;
  }

  /** Get or create a pending promise for a cache key. */
  getOrCreate<TData = unknown>(
    key: string,
    staleTime: number,
    fetcher: (signal?: AbortSignal) => Promise<TData>,
    options?: GetOrCreateOptions,
  ): Promise<TData> {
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

    if (entry?.promise) {
      return entry.promise as Promise<TData>;
    }

    const signal = options?.signal;
    const promise = fetcher(signal)
      .then((data) => {
        const current = this.entries.get(key);
        if (current?.promise === promise) {
          this.entries.delete(key);
          this.entries.set(key, {
            data,
            timestamp: Date.now(),
            promise: undefined,
            settledPromise: promise,
            settledError: undefined,
            errorTimestamp: undefined,
            epoch: activeEpoch,
          });
          this.notifyKey(key);
        }
        return data;
      })
      .catch((err: unknown) => {
        const current = this.entries.get(key);
        if (current?.promise === promise) {
          current.promise = undefined;
          if (retainError && !signal?.aborted) {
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

    if (retainError) {
      promise.catch(() => undefined);
    }

    if (entry) {
      entry.promise = promise;
      this.touchEntry(key, entry);
    } else {
      this.ensureCapacity(key);
      this.entries.set(key, { data: null, timestamp: 0, promise, epoch: activeEpoch });
    }

    return promise;
  }

  /** Set a cache entry directly. */
  set(key: string, data: unknown): void {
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
      settledPromise: Promise.resolve(data),
    });
    this.notifyKey(key);
  }

  private touchEntry(key: string, entry: CacheEntry): void {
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
      if (candidate === excludeKey) continue;
      fallbackKey ??= candidate;
      if (!this.keyListeners.has(candidate)) {
        this.entries.delete(candidate);
        this.epochs.delete(candidate);
        this.keyVersions.delete(candidate);
        return;
      }
    }
    if (fallbackKey !== undefined) {
      this.entries.delete(fallbackKey);
    }
  }

  /** Invalidate cache entries. If pattern is provided, only matching keys (prefix). */
  invalidate(pattern?: string): void {
    this._version += 1;
    if (!pattern) {
      this.entries.clear();
      this.epochs.clear();
      this.keyVersions.clear();
      this.baseEpoch += 1;
      this._globalInvalidateVersion = this._version;
      this.notify([...this.keyListeners.keys()]);
      return;
    }

    const matching = new Set<string>();
    for (const keys of [this.entries.keys(), this.epochs.keys(), this.keyListeners.keys()]) {
      for (const key of keys) {
        if (key.startsWith(pattern)) matching.add(key);
      }
    }
    for (const key of matching) {
      this.entries.delete(key);
      this.epochs.set(key, (this.epochs.get(key) ?? 0) + 1);
      this.keyVersions.set(key, this._version);
    }
    this.notify(matching);
  }

  /** Subscribe to cache changes. Returns unsubscribe function. */
  onChange(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  private notifyKey(key: string): void {
    this._version += 1;
    this.keyVersions.set(key, this._version);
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

/** Module-level singleton shared across all hooks. */
export const queryCache = new QueryCache();
