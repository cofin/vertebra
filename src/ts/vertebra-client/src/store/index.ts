/**
 * Session Store following the Google ADK pattern.
 * Provides lifecycle-aware state management with persistence prefixes.
 */
export type StoreListener = (key: string, value: unknown) => void;

class SessionStore {
  private state: Map<string, unknown> = new Map();
  private listeners: Set<StoreListener> = new Set();

  /**
   * Set a value in the store.
   * - user: prefix -> Persists to localStorage
   * - temp: prefix -> Memory only, cleared on reload (default Map behavior)
   */
  set(key: string, value: unknown): void {
    this.state.set(key, value);

    if (key.startsWith("user:")) {
      this.saveToDisk(key, value);
    }

    this.notify(key, value);
  }

  /**
   * Get a value from the store.
   */
  get<T = unknown>(key: string): T | undefined {
    if (this.state.has(key)) return this.state.get(key) as T;
    if (!key.startsWith("user:")) return undefined;
    try {
      if (typeof localStorage === "undefined") return undefined;
      const raw = localStorage.getItem(`vtb:${key}`);
      if (!raw) return undefined;
      const parsed: unknown = JSON.parse(raw);
      this.state.set(key, parsed);
      return parsed as T;
    } catch {
      return undefined;
    }
  }

  /**
   * Remove a value from the store.
   */
  delete(key: string): void {
    this.state.delete(key);
    if (key.startsWith("user:")) {
      try {
        if (typeof localStorage !== "undefined") localStorage.removeItem(`vtb:${key}`);
      } catch {
        // A blocked storage origin must still notify in-memory subscribers.
      }
    }
    this.notify(key, undefined);
  }

  /**
   * Subscribe to changes in the store.
   */
  subscribe(callback: StoreListener): () => void {
    this.listeners.add(callback);
    return () => this.listeners.delete(callback);
  }

  private notify(key: string, value: unknown): void {
    for (const listener of this.listeners) {
      listener(key, value);
    }
  }

  private saveToDisk(key: string, value: unknown): void {
    try {
      if (typeof localStorage === "undefined") return;
      localStorage.setItem(`vtb:${key}`, JSON.stringify(value));
    } catch (e) {
      console.warn("Failed to persist to localStorage:", e);
    }
  }
}

/** Create an isolated SessionStore instance (recommended for SSR request isolation). */
export function createSessionStore(): SessionStore {
  return new SessionStore();
}

/** Default browser SessionStore instance. For SSR, prefer {@link createSessionStore} per request. */
export const store = createSessionStore();
export { SessionStore };
