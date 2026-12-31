import { describe, expect, it } from "vitest";
import { toError } from "../src/internal/query_controller";

describe("internal/query_controller", () => {
  it("normalizes Error and non-Error values via toError", () => {
    const existing = new Error("boom");
    expect(toError(existing)).toBe(existing);
    expect(toError("plain failure").message).toBe("plain failure");
    expect(toError(42).message).toBe("42");
  });
});
