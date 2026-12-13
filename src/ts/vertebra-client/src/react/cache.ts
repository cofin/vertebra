/**
 * Lightweight query cache for React hooks.
 *
 * Map-based, keyed on `method:path:JSON(input)`. Supports staleTime
 * semantics and pattern-based invalidation.
 */

function canonicalize(value: unknown): unknown {
  if (value === null || typeof value !== "object") {
    return value;
  }
  if (value instanceof Date) return value.toJSON();
  if (Array.isArray(value)) {
    return value.map(canonicalize);
  }
  const obj = value as Record<string, unknown>;
  const sortedKeys = Object.keys(obj).sort();
  const result: Record<string, unknown> = Object.create(null);
  for (const key of sortedKeys) {
    result[key] = canonicalize(obj[key]);
  }
  return result;
}

export interface CacheEntry {
  data: unknown;
  timestamp: number;
  promise?: Promise<unknown> | null;
  settledPromise?: Promise<unknown>;
  epoch: number;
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
    if (!entry) return undefined;
    if (entry.epoch !== this.getEpoch(key)) {
      return undefined;
    }
    if (staleTime > 0 && Date.now() - entry.timestamp >= staleTime) {
      return undefined;
    }
    return entry;
  }

  /** Get or create a pending promise for a cache key. */
  getOrCreate<TData = unknown>(key: string, staleTime: number, fetcher: () => Promise<TData>): Promise<TData> {
    const activeEpoch = this.getEpoch(key);
    const entry = this.entries.get(key);

    if (entry?.settledPromise && entry.epoch === activeEpoch) {
      if (staleTime === 0 || Date.now() - entry.timestamp < staleTime) {
        return entry.settledPromise as Promise<TData>;
      }
    }

    if (entry?.promise) {
      return entry.promise as Promise<TData>;
    }

    const promise = fetcher()
      .then((data) => {
        const current = this.entries.get(key);
        if (current?.promise === promise) {
          this.entries.set(key, {
            data,
            timestamp: Date.now(),
            promise: undefined,
            settledPromise: promise,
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
          if (!current.settledPromise) {
            this.entries.delete(key);
          }
        }
        throw err;
      });

    if (entry) {
      entry.promise = promise;
    } else {
      this.entries.set(key, { data: null, timestamp: 0, promise, epoch: activeEpoch });
    }

    return promise;
  }

  /** Set a cache entry directly. */
  set(key: string, data: unknown): void {
    this.entries.set(key, {
      data,
      timestamp: Date.now(),
      promise: undefined,
      epoch: this.getEpoch(key),
      settledPromise: Promise.resolve(data),
    });
    this.notifyKey(key);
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
