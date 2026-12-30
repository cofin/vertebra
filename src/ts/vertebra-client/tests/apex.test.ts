import { describe, expect, it } from "vitest";
import { ApexConflictError, type ApexGlobalNamespace, ApexOfflineOutbox, ApexRegion } from "../src/apex/index";
import { ApexConflictError as RootApexConflictError } from "../src/index";

describe("ApexRegion, reactive islands, and offline sync outbox", () => {
  it("reads and writes APEX page items and triggers Dynamic Actions", () => {
    const store = new Map<string, string>([["P12_ORDER_ID", "45001"]]);
    const events: Array<{ name: string; data: unknown }> = [];
    const fakeApex: ApexGlobalNamespace = {
      item: (name: string) => ({
        getValue: () => store.get(name) ?? "",
        setValue: (val: string) => {
          store.set(name, val);
        },
      }),
      event: {
        trigger: (_target: unknown, eventName: string, data?: unknown) => {
          events.push({ name: eventName, data });
        },
      },
    };

    const bridge = new ApexRegion({
      regionId: "order_fulfillment_region",
      appId: 105,
      pageId: 12,
      sessionId: 999888,
      apexGlobal: fakeApex,
    });

    expect(bridge.readPageItem("P12_ORDER_ID")).toBe("45001");
    bridge.writePageItem("P12_ORDER_ID", "45002", false, { recordOffline: true, etag: "v1" });
    expect(bridge.readPageItem("P12_ORDER_ID")).toBe("45002");
    expect(bridge.outbox.size).toBe(1);

    const triggered = bridge.triggerRegionEvent("vertebra:order-updated", {
      orderId: 45002,
    });
    expect(triggered).toBe(true);
    expect(events).toHaveLength(1);
    expect(events[0]?.name).toBe("vertebra:order-updated");
  });

  it("parses <vertebra-island> attributes and HTML markup cleanly", () => {
    const desc = ApexRegion.parseIslands({
      "data-component": "ApexOrderGrid",
      "data-region-id": "orders_ig",
      "data-live-channel": "apex:orders:105",
      "data-bound-items": "P12_ORDER_ID,P12_STATUS",
      "data-props": JSON.stringify({ warehouseId: 204 }),
    });
    expect(desc.componentName).toBe("ApexOrderGrid");
    expect(desc.regionId).toBe("orders_ig");
    expect(desc.liveChannel).toBe("apex:orders:105");
    expect(desc.boundItems).toEqual(["P12_ORDER_ID", "P12_STATUS"]);
    expect(desc.props).toEqual({ warehouseId: 204 });

    const islands = ApexRegion.parseIslands(
      `<vertebra-island data-component="ApexOrderGrid" data-props='{"warehouseId":204}'></vertebra-island>`,
    );
    expect(islands).toHaveLength(1);
    expect(islands[0]?.componentName).toBe("ApexOrderGrid");
    expect(islands[0]?.props).toEqual({ warehouseId: 204 });

    const entityDesc = ApexRegion.parseIslands({
      "data-component": "EntityCard",
      "data-props": '{"quote":"a&#39;b","tag":"&lt;em&gt;ok&lt;/em&gt;","double":"&amp;lt;script&amp;gt; &amp;#39;"}',
    });
    expect(entityDesc.props).toEqual({
      quote: "a'b",
      tag: "<em>ok</em>",
      double: "&lt;script&gt; &#39;",
    });

    const quotedGtIslands = ApexRegion.parseIslands(
      `<vertebra-island data-component="Chart" data-props='{"a": "x>y"}'></vertebra-island>` +
        `<vertebra-island data-component="Badge" data-region-id="a>b" data-props='{"label":"1>0"}'></vertebra-island>`,
    );
    expect(quotedGtIslands).toHaveLength(2);
    expect(quotedGtIslands[0]?.componentName).toBe("Chart");
    expect(quotedGtIslands[0]?.props).toEqual({ a: "x>y" });
    expect(quotedGtIslands[1]?.componentName).toBe("Badge");
    expect(quotedGtIslands[1]?.regionId).toBe("a>b");
    expect(quotedGtIslands[1]?.props).toEqual({ label: "1>0" });
  });

  it("deduplicates offline item mutations and preserves HLC ordering in ApexOfflineOutbox", () => {
    const outbox = new ApexOfflineOutbox(4);
    outbox.enqueueItemMutation("orders_ig", "P12_STATUS", "DRAFT", { nowMs: 1000 });
    outbox.enqueueItemMutation("orders_ig", "P12_STATUS", "APPROVED", { nowMs: 1000 });
    outbox.enqueueRowMutation(
      "orders_ig",
      "duality_patch",
      { orderId: 45001, qty: 10 },
      { etag: "etag-1", nowMs: 1001 },
    );

    expect(outbox.size).toBe(2);
    const batch = outbox.drain();
    expect(batch).toHaveLength(2);
    expect(batch[0]?.operation).toBe("set_item");
    expect(batch[0]?.value).toBe("APPROVED");
    expect(batch[1]?.operation).toBe("duality_patch");
    expect(batch[1]?.hlcTimestamp).toBeGreaterThan(batch[0]?.hlcTimestamp ?? 0);
  });

  it("produces monotonic bigint HLC timestamps and unique mutationIds at 2026 Unix timestamps", () => {
    const outbox = new ApexOfflineOutbox(128);
    const nowMs = 1_797_000_000_000;
    const entries = Array.from({ length: 16 }, (_, idx) =>
      outbox.enqueueRowMutation("orders_ig", "row_upsert", { row: idx }, { nowMs }),
    );

    const drained = outbox.drain();
    expect(drained).toHaveLength(16);
    const mutationIds = new Set(drained.map((entry) => entry.mutationId));
    expect(mutationIds.size).toBe(16);

    for (let i = 0; i < drained.length; i++) {
      const entry = drained[i];
      expect(typeof entry?.hlcTimestamp).toBe("bigint");
      expect(entry?.hlcTimestamp).toBe((BigInt(nowMs) << 16n) | BigInt(i));
      expect(entry?.mutationId).toBe(`orders_ig:row_upsert:${entry?.hlcTimestamp}`);
      if (i > 0) {
        const prev = entries[i - 1];
        expect(entry && prev && entry.hlcTimestamp > prev.hlcTimestamp).toBe(true);
      }
    }

    const itemEntry = outbox.enqueueItemMutation("orders_ig", "P12_TOTAL", "99", { nowMs });
    expect(typeof itemEntry.hlcTimestamp).toBe("bigint");
    expect(itemEntry.hlcTimestamp).toBe((BigInt(nowMs) << 16n) | 16n);
    expect(itemEntry.mutationId).toBe(`orders_ig:P12_TOTAL:${itemEntry.hlcTimestamp}`);
  });

  it("rolls over wallMs and resets logicalCounter when exceeding 0xffff in the same millisecond", () => {
    const total = 0x10002;
    const outbox = new ApexOfflineOutbox(total + 4);
    const nowMs = 1_797_000_000_000;

    for (let i = 0; i < total; i++) {
      outbox.enqueueRowMutation("orders_ig", "row_upsert", { i }, { nowMs });
    }

    const drained = outbox.drain();
    expect(drained).toHaveLength(total);
    expect(drained[0]?.hlcTimestamp).toBe((BigInt(nowMs) << 16n) | 0n);
    expect(drained[0xffff]?.hlcTimestamp).toBe((BigInt(nowMs) << 16n) | 0xffffn);
    expect(drained[0x10000]?.hlcTimestamp).toBe((BigInt(nowMs + 1) << 16n) | 0n);
    expect(drained[0x10001]?.hlcTimestamp).toBe((BigInt(nowMs + 1) << 16n) | 1n);
    expect(new Set(drained.map((entry) => entry.mutationId)).size).toBe(total);
  });

  it("exposes ApexRegion.enqueueRowMutation and serialized flush with ApexConflictError and concurrent edit safety (t24)", async () => {
    const region = new ApexRegion({ regionId: "orders_ig", appId: 105, pageId: 12, sessionId: 1 });
    const m1 = region.enqueueRowMutation("row_upsert", { id: 1 }, { etag: "e1", nowMs: 100 });
    const m2 = region.enqueueRowMutation("row_delete", { id: 2 }, { etag: "e2", nowMs: 101 });
    const m3 = region.enqueueRowMutation("duality_patch", { id: 3 }, { etag: "e3", nowMs: 102 });
    expect([m1.regionId, m2.regionId, m3.regionId]).toEqual(["orders_ig", "orders_ig", "orders_ig"]);

    // Flush #1: m1 succeeds (200), m2 conflicts (409) -> throws ApexConflictError, m2+m3 & ETags preserved
    const sentIds: string[] = [];
    let editDuringSend = false;
    const conflictErr = await region
      .flush(async (entry) => {
        sentIds.push(entry.mutationId);
        if (entry === m1 && !editDuringSend) {
          editDuringSend = true;
          region.writePageItem("P12_NOTE", "concurrent", false, { recordOffline: true });
        }
        return entry === m1 ? 200 : 409;
      })
      .catch((e: unknown) => e);

    expect(conflictErr).toBeInstanceOf(ApexConflictError);
    expect(conflictErr).toBeInstanceOf(RootApexConflictError);
    expect((conflictErr as ApexConflictError).mutationId).toBe(m2.mutationId);
    expect((conflictErr as ApexConflictError).status).toBe(409);
    expect(sentIds).toEqual([m1.mutationId, m2.mutationId]);
    expect(region.outbox.size).toBe(3); // m2, m3, plus concurrent item edit

    // Network failure removes nothing
    await expect(
      region.flush(async () => {
        throw new Error("offline");
      }),
    ).rejects.toThrow("offline");
    expect(region.outbox.size).toBe(3);

    // Retry succeeds and reports accepted count, preserving ETags
    const retried: Array<{ id: string; etag?: string }> = [];
    const accepted = await region.flush(async (entry) => {
      retried.push({ id: entry.mutationId, etag: entry.etag });
      return 204;
    });
    expect(accepted).toBe(3);
    expect(retried.slice(0, 2)).toEqual([
      { id: m2.mutationId, etag: "e2" },
      { id: m3.mutationId, etag: "e3" },
    ]);
    expect(region.outbox.size).toBe(0);
  });

  it("returns empty props for non-object data-props, avoids double-decoding entities, and rolls HLC cleanly", () => {
    const islands = ApexRegion.parseIslands(
      '<vertebra-island data-component="A" data-props="[1,2]"></vertebra-island>' +
        '<vertebra-island data-component="B" data-props="{&quot;text&quot;:&quot;&amp;quot;&quot;}"></vertebra-island>',
    );
    expect(islands[0]?.props).toEqual({});
    expect(islands[1]?.props).toEqual({ text: "&quot;" });

    const outbox = new ApexOfflineOutbox();
    const overflowWall = 0x1_0000_0000_0005;
    const entry = outbox.enqueueItemMutation("R1", "P1_X", "v", { nowMs: overflowWall });
    expect((entry.hlcTimestamp as bigint) >> 16n).toBe(BigInt(overflowWall) & 0x0000ffffffffffffn);
  });
});
