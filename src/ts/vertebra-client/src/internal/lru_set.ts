/**
 * O(1) bounded LRU string set using native Set insertion order.
 */

export class BoundedKeySet {
  private readonly set = new Set<string>();
  readonly capacity: number;

  constructor(capacity = 1024) {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new RangeError("BoundedKeySet capacity must be a positive integer");
    }
    this.capacity = capacity;
  }

  has(key: string): boolean {
    if (!this.set.has(key)) {
      return false;
    }
    this.set.delete(key);
    this.set.add(key);
    return true;
  }

  add(key: string): boolean {
    if (this.set.has(key)) {
      this.set.delete(key);
      this.set.add(key);
      return false;
    }
    this.set.add(key);
    if (this.set.size > this.capacity) {
      const oldest = this.set.keys().next().value;
      if (oldest !== undefined) {
        this.set.delete(oldest);
      }
    }
    return true;
  }

  get size(): number {
    return this.set.size;
  }

  clear(): void {
    this.set.clear();
  }
}
