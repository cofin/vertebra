import { describe, expect, it } from "vitest";
import { BoundedKeySet } from "../src/internal/lru_set";

describe("BoundedKeySet (LRU)", () => {
  it("promotes keys on has() and evicts the least recently observed key after insertion over capacity", () => {
    const keys = new BoundedKeySet(2);
    expect(keys.add("A")).toBe(true);
    expect(keys.add("B")).toBe(true);
    expect(keys.has("A")).toBe(true);
    expect(keys.add("C")).toBe(true);

    expect(keys.has("A")).toBe(true);
    expect(keys.has("C")).toBe(true);
    expect(keys.has("B")).toBe(false);
    expect(keys.size).toBe(2);
  });

  it("promotes keys on duplicate add() and returns false", () => {
    const keys = new BoundedKeySet(2);
    expect(keys.add("A")).toBe(true);
    expect(keys.add("B")).toBe(true);
    expect(keys.add("A")).toBe(false);
    expect(keys.add("C")).toBe(true);

    expect(keys.has("A")).toBe(true);
    expect(keys.has("C")).toBe(true);
    expect(keys.has("B")).toBe(false);
  });

  it("validates capacity and clears entries", () => {
    expect(() => new BoundedKeySet(0)).toThrow(RangeError);
    expect(() => new BoundedKeySet(-1)).toThrow(RangeError);
    expect(() => new BoundedKeySet(1.5)).toThrow(RangeError);

    const keys = new BoundedKeySet(3);
    keys.add("x");
    keys.clear();
    expect(keys.size).toBe(0);
    expect(keys.has("x")).toBe(false);
  });
});
