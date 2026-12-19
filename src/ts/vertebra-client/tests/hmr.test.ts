import { afterEach, describe, expect, it, vi } from "vitest";
import { HotReloadClient } from "../src/hmr/index";

describe("HotReloadClient", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("constructs without side effects and reports disconnected before connect", () => {
    const client = new HotReloadClient("/__vertebra/hmr");
    expect(client.isConnected()).toBe(false);
  });
});
