import { describe, expect, it, vi } from "vitest";
import {
  A2UI_BASIC_CATALOG_ID,
  A2UI_PROTOCOL_VERSION,
  A2UI_STANDARD_CATALOG_IDS,
  type A2UIError,
  type A2UIMessage,
  A2UISurfaceStore,
  type A2UISurfaceStoreEvent,
  createA2UIActionPayload,
  escapeA2UIText,
  isA2UIPathBinding,
  projectA2UISurface,
  renderA2UISurfaceToHtml,
  resolveA2UIBinding,
  resolveA2UIPointer,
} from "../../src/agent/a2ui";
import { applyPointerUpdate } from "../../src/agent/a2ui/pointer";

function deleteAtPointer(
  root: Readonly<Record<string, unknown>>,
  segments: readonly string[],
): Record<string, unknown> {
  const outcome = applyPointerUpdate(root, segments, undefined, "delete");
  return outcome.ok ? outcome.dataModel : (root as Record<string, unknown>);
}

function upsertAtPointer(
  root: Readonly<Record<string, unknown>>,
  segments: readonly string[],
  value: unknown,
  mode: "replace" | "merge",
): Record<string, unknown> {
  const outcome = applyPointerUpdate(root, segments, value, mode);
  return outcome.ok ? outcome.dataModel : (root as Record<string, unknown>);
}

describe("A2UI structural sharing", () => {
  it("keeps every standard catalog ID unique", () => {
    expect(new Set(A2UI_STANDARD_CATALOG_IDS).size).toBe(A2UI_STANDARD_CATALOG_IDS.length);
  });
  it("copies only the path and detaches incoming payloads in replace and merge modes", () => {
    const state = { a: { b: { c: 1, keep: {} }, sibling: {} }, unrelated: {} };
    const payload = { child: [4] };
    const updated = upsertAtPointer(state, ["a", "b", "c"], payload, "replace");
    expect(updated).not.toBe(state);
    expect(updated.a).not.toBe(state.a);
    expect(resolveA2UIPointer("/a/b", updated)).not.toBe(state.a.b);
    expect(resolveA2UIPointer("/a/sibling", updated)).toBe(state.a.sibling);
    expect(updated.unrelated).toBe(state.unrelated);
    const merged = upsertAtPointer(state, ["a"], { b: payload }, "merge");
    expect(merged.unrelated).toBe(state.unrelated);
    expect(resolveA2UIPointer("/a/b/keep", merged)).toBe(state.a.b.keep);
    expect(resolveA2UIPointer("/a/sibling", merged)).toBe(state.a.sibling);
    payload.child.push(9);
    expect(resolveA2UIPointer("/a/b/c/child", updated)).toEqual([4]);
    expect(resolveA2UIPointer("/a/b/child", merged)).toEqual([4]);
    expect(state.a.b.c).toBe(1);
  });

  it("copies modified arrays and leaves invalid writes and missing deletes untouched", () => {
    const state = { items: [{ id: 1 }, { id: 2 }], sibling: {} };
    for (const index of ["1", "2", "-"]) {
      const result = upsertAtPointer(state, ["items", index], { id: 3 }, "replace");
      expect(result.items).not.toBe(state.items);
      expect(result.sibling).toBe(state.sibling);
      expect(resolveA2UIPointer("/items/0", result)).toBe(state.items[0]);
      expect(resolveA2UIPointer(index === "1" ? "/items/1" : "/items/2", result)).toEqual({ id: 3 });
    }
    const deleted = deleteAtPointer(state, ["items", "0"]);
    expect(deleted.items).toEqual([{ id: 2 }]);
    expect(resolveA2UIPointer("/items/0", deleted)).toBe(state.items[1]);
    expect(deleted.sibling).toBe(state.sibling);
    expect(state.items).toEqual([{ id: 1 }, { id: 2 }]);
    for (const index of ["01", "bad", "1.5", "-1", "4294967294"]) {
      expect(deleteAtPointer(state, ["items", index])).toBe(state);
      expect(upsertAtPointer(state, ["items", index, "id"], 7, "replace")).toBe(state);
    }
    expect(deleteAtPointer(state, ["items", "1", "missing"])).toBe(state);
    expect(deleteAtPointer(state, ["missing", "x"])).toBe(state);
  });

  it("updates and deletes deep pointers without consuming the JavaScript call stack", () => {
    const store = new A2UISurfaceStore();
    const surfaceId = "deep";
    store.processMessage({ createSurface: { surfaceId } });
    const path = "/a".repeat(12000);
    const update = (value: unknown) => store.processMessage({ updateDataModel: { surfaceId, path, value } });
    expect(update(42).ok).toBe(true);
    const before = store.getSurface(surfaceId)?.dataModel;
    expect(resolveA2UIPointer(path, before)).toBe(42);
    expect(update(null).ok).toBe(true);
    expect(resolveA2UIPointer(path, store.getSurface(surfaceId)?.dataModel)).toBeUndefined();
    expect(resolveA2UIPointer(path, before)).toBe(42);
  });

  it("rejects incomplete and invalid pointer escapes without interpreting them as literal keys", () => {
    const store = new A2UISurfaceStore();
    const surfaceId = "escaped";
    const dataModel = { "~": 1, "~2": 2, "~1": 3, "/": 4 };
    store.processMessage({ createSurface: { surfaceId, dataModel } });
    const before = store.getSurface(surfaceId);
    for (const path of ["/~", "/~2", "/a/~b", "/a/~~1"]) {
      expect(resolveA2UIPointer(path, dataModel)).toBeUndefined();
      const result = store.processMessage({ updateDataModel: { surfaceId, path, value: 5 } });
      expect(result.error?.code).toBe("INVALID_PATH");
      expect(store.getSurface(surfaceId)).toBe(before);
    }
    expect(resolveA2UIPointer("/~0", dataModel)).toBe(1);
    expect(resolveA2UIPointer("/~02", dataModel)).toBe(2);
    expect(resolveA2UIPointer("/~01", dataModel)).toBe(3);
    expect(resolveA2UIPointer("/~1", dataModel)).toBe(4);
  });

  it("rejects sparse or non-integer array updates without changing the surface", () => {
    const store = new A2UISurfaceStore();
    const surfaceId = "prices";
    store.processMessage({ createSurface: { surfaceId, dataModel: { items: [5] } } });
    const original = store.getSurface(surfaceId);
    for (const path of ["/items/4294967294", "/items/1.1", "/items/abc/id"]) {
      const result = store.processMessage({ updateDataModel: { surfaceId, path, value: 7 } });
      expect(result.error?.code).toBe("INVALID_PATH");
      expect(store.getSurface(surfaceId)).toBe(original);
    }
    expect(store.processMessage({ updateDataModel: { surfaceId, path: "/items/0", value: 5 } }).ok).toBe(true);
  });

  it("preserves snapshots and sibling references on store updates, deletes and root merges", () => {
    const store = new A2UISurfaceStore();
    const surfaceId = "s";
    store.processMessage({ createSurface: { surfaceId, dataModel: { a: { x: 1 }, big: { nested: [1, 2, 3] } } } });
    const before = store.getSurface(surfaceId)?.dataModel;
    expect(before).toBeDefined();
    store.processMessage({ updateDataModel: { surfaceId, path: "/a/x", value: 2 } });
    const updated = store.getSurface(surfaceId)?.dataModel;
    expect(updated).not.toBe(before);
    expect(updated?.a).not.toBe(before?.a);
    expect(updated?.big).toBe(before?.big);
    expect(resolveA2UIPointer("/a/x", before)).toBe(1);
    store.processMessage({ updateDataModel: { surfaceId, path: "/a/x", value: null } });
    const deleted = store.getSurface(surfaceId)?.dataModel;
    expect(deleted?.big).toBe(before?.big);
    expect(resolveA2UIPointer("/a/x", updated)).toBe(2);
    expect(resolveA2UIPointer("/a/x", deleted)).toBeUndefined();
    store.processMessage({ updateDataModel: { surfaceId, path: "", op: "merge", value: null } });
    expect(store.getSurface(surfaceId)?.dataModel).toBe(deleted);
  });
});

describe("A2UI v1.0 processor and renderer", () => {
  it("processes createSurface, updateComponents, updateDataModel (replace/merge), and deleteSurface", () => {
    const store = new A2UISurfaceStore();

    const created = store.processMessage({
      version: A2UI_PROTOCOL_VERSION,
      createSurface: {
        surfaceId: "flight_search",
        catalogId: A2UI_BASIC_CATALOG_ID,
        sendDataModel: true,
        components: [
          { id: "root", component: "Card", title: { "@path": "/title" }, child: "summary" },
          { id: "summary", component: "Text", text: { "@path": "/greeting" } },
        ],
        dataModel: {
          title: "Flight Search",
          greeting: "Where to?",
          user: { name: "Ada", tier: "gold" },
          flights: [{ code: "LH458", price: 450 }],
        },
      },
    });
    expect(created).toEqual({ ok: true, surfaceId: "flight_search" });

    const s1 = store.getSurface("flight_search");
    expect(s1?.revision).toBe(1);
    expect(s1?.rootId).toBe("root");
    expect(s1?.components.size).toBe(2);

    // Incremental updateComponents
    const updatedComps = store.processMessage({
      version: "1.0",
      updateComponents: {
        surfaceId: "flight_search",
        components: [
          { id: "root", component: "Card", title: { "@path": "/title" }, children: ["summary", "cta"] },
          { id: "cta", component: "Button", label: "Book" },
        ],
      },
    });
    expect(updatedComps.ok).toBe(true);
    expect(store.getSurface("flight_search")?.components.size).toBe(3);

    // Nested replace upsert
    expect(
      store.processMessage({
        version: "1.0",
        updateDataModel: {
          surfaceId: "flight_search",
          path: "/greeting",
          value: "Updated greeting",
        },
      }).ok,
    ).toBe(true);
    expect(store.resolveBinding("flight_search", { "@path": "/greeting" })).toBe("Updated greeting");

    // Nested deep merge preserving sibling fields
    expect(
      store.processMessage({
        version: "1.0",
        updateDataModel: {
          surfaceId: "flight_search",
          path: "/user",
          op: "merge",
          value: { tier: "platinum", seat: "12A" },
        },
      }).ok,
    ).toBe(true);
    expect(store.resolveBinding("flight_search", { "@path": "/user" })).toEqual({
      name: "Ada",
      tier: "platinum",
      seat: "12A",
    });

    // Array element update and append
    expect(
      store.processMessage({
        version: "1.0",
        updateDataModel: {
          surfaceId: "flight_search",
          path: "/flights/0/price",
          value: 425,
        },
      }).ok,
    ).toBe(true);
    expect(
      store.processMessage({
        version: "1.0",
        updateDataModel: {
          surfaceId: "flight_search",
          path: "/flights/-",
          value: { code: "UA901", price: 510 },
        },
      }).ok,
    ).toBe(true);
    expect(store.resolveBinding("flight_search", { "@path": "/flights/0/price" })).toBe(425);
    expect(store.resolveBinding("flight_search", { "@path": "/flights/1/code" })).toBe("UA901");

    // Key deletion via null value
    expect(
      store.processMessage({
        version: "1.0",
        updateDataModel: {
          surfaceId: "flight_search",
          path: "/user/seat",
          value: null,
        },
      }).ok,
    ).toBe(true);
    expect(store.resolveBinding("flight_search", { "@path": "/user/seat" })).toBeUndefined();

    // Root merge preserves existing keys AND handles literal "code" property safely
    expect(
      store.processMessage({
        version: "1.0",
        updateDataModel: {
          surfaceId: "flight_search",
          path: "/",
          op: "merge",
          value: { code: "OK-200", currency: "USD" },
        },
      }).ok,
    ).toBe(true);
    expect(store.resolveBinding("flight_search", { "@path": "/code" })).toBe("OK-200");
    expect(store.resolveBinding("flight_search", { "@path": "/title" })).toBe("Flight Search");

    // Root replace overwrites entire model
    expect(
      store.processMessage({
        version: "1.0",
        updateDataModel: {
          surfaceId: "flight_search",
          value: { code: "FRESH", reset: true },
        },
      }).ok,
    ).toBe(true);
    expect(store.getSurface("flight_search")?.dataModel).toEqual({ code: "FRESH", reset: true });

    // deleteSurface removes surface cleanly
    const deleted = store.processMessage({
      version: "1.0",
      deleteSurface: { surfaceId: "flight_search" },
    });
    expect(deleted).toEqual({ ok: true, surfaceId: "flight_search" });
    expect(store.getSurface("flight_search")).toBeUndefined();
    expect(store.listSurfaceIds()).toEqual([]);
  });

  it("rejects unknown catalog IDs with structured A2UIError without throwing and accepts caller-allowed catalogs", () => {
    const errors: A2UIError[] = [];
    const store = new A2UISurfaceStore({
      allowedCatalogIds: ["https://acme.example/a2ui/custom/v1.json"],
      onError: (err) => errors.push(err),
    });

    const rejected = store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "untrusted",
        catalogId: "https://evil.example/unapproved-catalog.json",
      },
    });
    expect(rejected.ok).toBe(false);
    expect(rejected.error).toMatchObject({
      code: "UNKNOWN_CATALOG",
      surfaceId: "untrusted",
      catalogId: "https://evil.example/unapproved-catalog.json",
    });
    expect(store.getSurface("untrusted")).toBeUndefined();
    expect(store.getLastError()?.code).toBe("UNKNOWN_CATALOG");
    expect(errors).toHaveLength(1);

    // Allowed custom catalog succeeds
    const accepted = store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "custom_surface",
        catalogId: "https://acme.example/a2ui/custom/v1.json",
        components: [{ id: "root", component: "AcmeChart" }],
      },
    });
    expect(accepted.ok).toBe(true);
    expect(store.getSurface("custom_surface")?.catalogId).toBe("https://acme.example/a2ui/custom/v1.json");

    // Component-level unknown @catalogId rejected atomically
    const badMixin = store.processMessage({
      version: "1.0",
      updateComponents: {
        surfaceId: "custom_surface",
        components: [
          { id: "ok_child", component: "Text", text: "ok" },
          { id: "bad_child", component: "Widget", "@catalogId": "https://unknown.example/v1.json" },
        ],
      },
    });
    expect(badMixin.ok).toBe(false);
    expect(badMixin.error?.code).toBe("UNKNOWN_CATALOG");
    expect(badMixin.error?.componentId).toBe("bad_child");
    expect(store.getSurface("custom_surface")?.components.has("ok_child")).toBe(false);
  });

  it("evaluates RFC 6901 JSON Pointer @path bindings for nested, array, escaped, missing, and literal values", () => {
    const model = {
      outbound: {
        flight: { code: "LH458", price: 450 },
      },
      items: [{ title: "Alpha" }, { title: "Beta" }],
      "a/b": { "c~d": "escaped-hit" },
    };

    expect(isA2UIPathBinding({ "@path": "/outbound/flight/code" })).toBe(true);
    expect(isA2UIPathBinding({ path: "/outbound/flight/code" })).toBe(false);

    expect(resolveA2UIBinding({ "@path": "/outbound/flight/price" }, model)).toBe(450);
    expect(resolveA2UIBinding({ "@path": "/items/1/title" }, model)).toBe("Beta");
    expect(resolveA2UIBinding({ "@path": "/a~1b/c~0d" }, model)).toBe("escaped-hit");
    expect(resolveA2UIBinding({ "@path": "" }, model)).toBe(model);
    expect(resolveA2UIBinding({ "@path": "/" }, model)).toBe(model);

    // Missing / out-of-bounds / malformed / prototype paths safely return undefined or fallback
    expect(resolveA2UIBinding({ "@path": "/missing/branch" }, model)).toBeUndefined();
    expect(resolveA2UIBinding({ "@path": "/missing/branch" }, model, "fallback")).toBe("fallback");
    expect(resolveA2UIBinding({ "@path": "/items/99/title" }, model)).toBeUndefined();
    expect(resolveA2UIBinding({ "@path": "relative/without/slash" }, model)).toBeUndefined();
    expect(resolveA2UIPointer("/__proto__/toString", model)).toBeUndefined();
    expect(resolveA2UIPointer("/constructor/prototype", model)).toBeUndefined();

    // Literal objects containing `"path"` (no `@`) are preserved unchanged
    expect(resolveA2UIBinding({ path: "/outbound/flight/code" }, model)).toEqual({ path: "/outbound/flight/code" });

    // Recursive nested binding resolution
    expect(
      resolveA2UIBinding(
        {
          selectedCode: { "@path": "/outbound/flight/code" },
          labels: [{ "@path": "/items/0/title" }, "Static"],
        },
        model,
      ),
    ).toEqual({
      selectedCode: "LH458",
      labels: ["Alpha", "Static"],
    });
  });

  it("escapes HTML text cleanly and renders XSS-safe markup and structured render trees", () => {
    expect(escapeA2UIText(`<script>alert("x" & 'y')</script>`)).toBe(
      "&lt;script&gt;alert(&quot;x&quot; &amp; &#39;y&#39;)&lt;/script&gt;",
    );
    expect(escapeA2UIText(null)).toBe("");
    expect(escapeA2UIText(42)).toBe("42");

    const store = new A2UISurfaceStore();
    store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "xss_demo",
        components: [
          {
            id: "root",
            component: "Card",
            title: { "@path": "/heading" },
            children: { explicitList: ["body", "metric", "img", "btn"] },
          },
          { id: "body", component: "Text", text: { "@path": "/bio" } },
          { id: "metric", component: "Metric", label: "Score", value: { "@path": "/score" } },
          { id: "img", component: "Image", url: "javascript:alert(1)", alt: "Unsafe <img />" },
          { id: "btn", component: "Button", label: { "@path": "/missingLabel" } },
        ],
        dataModel: {
          heading: `Welcome <img src=x onerror=alert(1)>`,
          bio: `Hello "world" & <script>evil()</script>`,
          score: 98,
        },
      },
    });

    const surface = store.getSurface("xss_demo");
    expect(surface).toBeDefined();
    if (!surface) {
      throw new Error("Expected surface");
    }

    const tree = projectA2UISurface(surface);
    expect(tree?.component).toBe("Card");
    expect(tree?.children.map((c) => c.id)).toEqual(["body", "metric", "img", "btn"]);
    expect(tree?.children[1]?.props.value).toBe(98);

    const html = renderA2UISurfaceToHtml(surface);
    expect(html).not.toContain("<script>");
    expect(html).not.toContain("javascript:");
    expect(html).toContain("&lt;script&gt;evil()&lt;/script&gt;");
    expect(html).toContain("&lt;img src=x onerror=alert(1)&gt;");
    expect(html).toContain("<strong>98</strong>");
  });

  it("handles cyclic component graphs safely without infinite recursion", () => {
    const store = new A2UISurfaceStore();
    store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "cycle",
        components: [
          { id: "root", component: "Column", children: ["child_a"] },
          { id: "child_a", component: "Column", children: ["root"] },
        ],
      },
    });
    const surface = store.getSurface("cycle");
    expect(surface).toBeDefined();
    if (!surface) {
      throw new Error("Expected cycle surface");
    }
    const tree = projectA2UISurface(surface);
    expect(tree?.id).toBe("root");
    expect(tree?.children).toHaveLength(1);
    expect(tree?.children[0]?.children).toEqual([]);
  });

  it("notifies subscribed listeners on every mutation and stops after unsubscribe", () => {
    const store = new A2UISurfaceStore();
    const events: A2UISurfaceStoreEvent[] = [];
    const unsubscribe = store.subscribe((_surfaces, event) => {
      events.push(event);
    });
    const secondListener = vi.fn();
    const unsubSecond = store.subscribe(secondListener);

    const batch: A2UIMessage[] = [
      { version: "1.0", createSurface: { surfaceId: "s1", dataModel: { count: 1 } } },
      { version: "1.0", updateDataModel: { surfaceId: "s1", path: "/count", value: 2 } },
    ];
    store.processMessages(batch);
    expect(events.map((e) => e.type)).toEqual(["createSurface", "updateDataModel"]);
    expect(secondListener).toHaveBeenCalledTimes(2);

    unsubscribe();
    store.processMessage({ version: "1.0", deleteSurface: { surfaceId: "s1" } });
    expect(events).toHaveLength(2);
    expect(secondListener).toHaveBeenCalledTimes(3);
    unsubSecond();
  });

  it("rejects prototype-polluting and invalid paths in updateDataModel with structured INVALID_PATH errors", () => {
    const store = new A2UISurfaceStore();
    store.processMessage({ version: "1.0", createSurface: { surfaceId: "s1", dataModel: { ok: true } } });

    const badProto = store.processMessage({
      version: "1.0",
      updateDataModel: { surfaceId: "s1", path: "/__proto__/polluted", value: true },
    });
    expect(badProto.ok).toBe(false);
    expect(badProto.error?.code).toBe("INVALID_PATH");

    const badRelative = store.processMessage({
      version: "1.0",
      updateDataModel: { surfaceId: "s1", path: "no/leading/slash", value: 1 },
    });
    expect(badRelative.ok).toBe(false);
    expect(badRelative.error?.code).toBe("INVALID_PATH");
  });

  it("synthesizes A2UI v1.0 action payloads with resolved @path context bindings", () => {
    const payload = createA2UIActionPayload({
      surfaceId: "flight_search",
      sourceComponentId: "btn_select_lh458",
      name: "select_flight",
      timestamp: "2026-12-10T16:00:00.000Z",
      userMessage: "Selected flight LH458",
      dataModel: {
        selected: { id: "LH458", price: 450, refundable: false },
      },
      context: {
        flightId: { "@path": "/selected/id" },
        price: { "@path": "/selected/price" },
        refundable: { "@path": "/selected/refundable" },
        missingField: { "@path": "/does/not/exist" },
        quantity: 2,
      },
      metadata: { source: "web" },
    });

    expect(payload).toEqual({
      version: "1.0",
      action: {
        name: "select_flight",
        surfaceId: "flight_search",
        sourceComponentId: "btn_select_lh458",
        timestamp: "2026-12-10T16:00:00.000Z",
        userMessage: "Selected flight LH458",
        context: {
          flightId: "LH458",
          price: 450,
          refundable: false,
          quantity: 2,
        },
        metadata: { source: "web" },
      },
    });
  });

  it("handles unknown surfaces, malformed messages, and Table/Form/TextField/Image HTML rendering cleanly", () => {
    const store = new A2UISurfaceStore();
    expect(store.processMessage(null)).toMatchObject({ ok: false, error: { code: "INVALID_MESSAGE" } });
    expect(store.processMessage({})).toMatchObject({ ok: false, error: { code: "INVALID_MESSAGE" } });
    expect(
      store.processMessage({
        updateComponents: { surfaceId: "missing", components: [{ id: "root", component: "Text", text: "x" }] },
      }),
    ).toMatchObject({ ok: false, error: { code: "UNKNOWN_SURFACE", surfaceId: "missing" } });
    expect(
      store.processMessage({
        updateDataModel: { surfaceId: "missing", path: "/a", value: 1 },
      }),
    ).toMatchObject({ ok: false, error: { code: "UNKNOWN_SURFACE", surfaceId: "missing" } });

    store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "report",
        components: [
          { id: "root", component: "Form", children: ["tbl", "field", "pic", "sep"] },
          {
            id: "tbl",
            component: "Table",
            columns: ["Flight", "Price"],
            rows: [{ Flight: "LH458", Price: { "@path": "/price" } }, ["<b>UA901</b>", "$510"]],
          },
          { id: "field", component: "TextField", label: "Notes", value: { "@path": "/note" } },
          { id: "pic", component: "Image", url: "https://cdn.example.com/logo.png", alt: "Logo" },
          { id: "sep", component: "Divider" },
        ],
        dataModel: { price: "$450", note: `A"B` },
      },
    });

    const surface = store.getSurface("report");
    expect(surface).toBeDefined();
    if (!surface) {
      throw new Error("Expected report surface");
    }
    const html = renderA2UISurfaceToHtml(surface);
    expect(html).toContain("<th>Flight</th><th>Price</th>");
    expect(html).toContain("<td>LH458</td><td>$450</td>");
    expect(html).toContain("&lt;b&gt;UA901&lt;/b&gt;");
    expect(html).toContain(`value="A&quot;B"`);
    expect(html).toContain(`src="https://cdn.example.com/logo.png"`);
    expect(html).toContain("<hr ");
  });

  it("accepts the default Python Surface catalog ID without custom allowlisting", () => {
    const store = new A2UISurfaceStore();
    const res = store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "py_default",
        catalogId: "https://a2ui.org/catalogs/standard/v1.0",
        components: [{ id: "root", component: "Text", text: "Synced" }],
      },
    });
    expect(res.ok).toBe(true);
    expect(store.getSurface("py_default")?.catalogId).toBe("https://a2ui.org/catalogs/standard/v1.0");
  });

  it.each([
    { url: "//evil.example/a.png", allowed: false },
    { url: "/\\evil.example/a.png", allowed: false },
    { url: "/\t/evil.example/a.png", allowed: false },
    { url: " /\r\n/evil.example/a.png", allowed: false },
    { url: "/assets/logo.png", allowed: true },
    { url: "#anchor", allowed: true },
  ])("sanitizes Image URL $url in renderA2UISurfaceToHtml", ({ url, allowed }) => {
    const store = new A2UISurfaceStore();
    store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "img_surface",
        components: [{ id: "root", component: "Image", url, alt: "Preview" }],
      },
    });
    const surface = store.getSurface("img_surface");
    expect(surface).toBeDefined();
    if (!surface) {
      throw new Error("Expected img_surface");
    }
    const html = renderA2UISurfaceToHtml(surface);
    if (allowed) {
      expect(html).toContain(`<img data-a2ui-id="root" data-a2ui-component="Image" src="${url}" alt="Preview" />`);
    } else {
      expect(html).toBe(
        `<div data-a2ui-surface="img_surface" data-a2ui-catalog="${A2UI_BASIC_CATALOG_ID}"><div data-a2ui-id="root" data-a2ui-component="Image">Preview</div></div>`,
      );
    }
  });

  it("enforces version, capacity limits, missing delete, and atomic rejection without partial notification (t20)", () => {
    expect(() => new A2UISurfaceStore({ maxSurfaces: 0 })).toThrow(RangeError);
    expect(() => new A2UISurfaceStore({ maxSurfaces: 1.5 })).toThrow(RangeError);
    expect(() => new A2UISurfaceStore({ maxComponentsPerSurface: -1 })).toThrow(RangeError);

    const events: A2UISurfaceStoreEvent[] = [];
    const store = new A2UISurfaceStore({
      maxSurfaces: 2,
      maxComponentsPerSurface: 2,
      allowedCatalogIds: ["https://custom.example/catalog.json"],
    });
    store.subscribe((_s, ev) => events.push(ev));

    // Wrong version rejected
    const badVer = store.processMessage({ version: "2.0", createSurface: { surfaceId: "s1" } });
    expect(badVer).toMatchObject({ ok: false, error: { code: "INVALID_MESSAGE" } });
    expect(store.getSurface("s1")).toBeUndefined();

    // Missing surface delete returns UNKNOWN_SURFACE
    expect(store.processMessage({ deleteSurface: { surfaceId: "nope" } })).toMatchObject({
      ok: false,
      error: { code: "UNKNOWN_SURFACE" },
    });

    // Insert up to maxSurfaces=2, replace at cap succeeds, 3rd distinct surface fails
    expect(
      store.processMessage({
        createSurface: {
          surfaceId: "s1",
          catalogId: "https://custom.example/catalog.json",
          components: [
            { id: "c1", component: "Text", text: "a" },
            { id: "c2", component: "Text", text: "b" },
          ],
        },
      }).ok,
    ).toBe(true);
    expect(store.processMessage({ createSurface: { surfaceId: "s2" } }).ok).toBe(true);
    expect(store.processMessage({ createSurface: { surfaceId: "s3" } })).toMatchObject({
      ok: false,
      error: { code: "INVALID_MESSAGE" },
    });
    // Replacing s2 at cap succeeds
    expect(store.processMessage({ createSurface: { surfaceId: "s2", dataModel: { replaced: true } } }).ok).toBe(true);

    // Component replacement at cap succeeds, new 3rd component fails atomically
    const beforeS1 = store.getSurface("s1");
    expect(
      store.processMessage({
        updateComponents: { surfaceId: "s1", components: [{ id: "c1", component: "Text", text: "updated" }] },
      }).ok,
    ).toBe(true);
    const afterUpdate = store.getSurface("s1");
    expect(afterUpdate).not.toBe(beforeS1);
    const eventsBeforeFail = events.length;
    expect(
      store.processMessage({
        updateComponents: {
          surfaceId: "s1",
          components: [
            { id: "c1", component: "Text", text: "never-committed" },
            { id: "c3", component: "Text", text: "over-cap" },
          ],
        },
      }),
    ).toMatchObject({ ok: false, error: { code: "INVALID_MESSAGE" } });
    expect(store.getSurface("s1")).toBe(afterUpdate);
    expect(events.length).toBe(eventsBeforeFail + 1);
    expect(events.at(-1)?.type).toBe("error");

    // Delete and reuse freed surface slot
    expect(store.processMessage({ deleteSurface: { surfaceId: "s2" } }).ok).toBe(true);
    expect(store.processMessage({ createSurface: { surfaceId: "s3" } }).ok).toBe(true);
  });

  it("rejects invalid delete and scalar intermediate paths with INVALID_PATH while preserving model identity (t21)", () => {
    const store = new A2UISurfaceStore();
    store.processMessage({
      createSurface: {
        surfaceId: "paths",
        dataModel: { scalar: 42, items: [{ id: 1 }], obj: { keep: true } },
      },
    });
    const beforeModel = store.getSurface("paths")?.dataModel;

    for (const bad of [
      { path: "/items/01", value: null },
      { path: "/items/5", value: null },
      { path: "/scalar/nested", value: 1 },
      { path: "/scalar/nested", value: null },
      { path: "/__proto__/x", value: null },
    ]) {
      const res = store.processMessage({ updateDataModel: { surfaceId: "paths", ...bad } });
      expect(res).toMatchObject({ ok: false, error: { code: "INVALID_PATH" } });
      expect(store.getSurface("paths")?.dataModel).toBe(beforeModel);
    }

    // Valid missing-property delete is a no-op that preserves model identity
    const noop = store.processMessage({ updateDataModel: { surfaceId: "paths", path: "/obj/missing", value: null } });
    expect(noop.ok).toBe(true);
    expect(store.getSurface("paths")?.dataModel).toBe(beforeModel);
  });

  it("enforces 4096 visit and 64 depth budgets, excludes @metadata/@accessibility/@checks, and guards Table columns (t22)", () => {
    const store = new A2UISurfaceStore();

    // Small diamond within budget succeeds and excludes structural @-keys from props while keeping source metadata
    store.processMessage({
      createSurface: {
        surfaceId: "diamond",
        rootId: "root",
        components: [
          {
            id: "root",
            component: "Card",
            title: "Diamond",
            "@metadata": { secret: 1 },
            "@accessibility": { role: "region" },
            "@checks": [{ rule: "nonempty" }],
            children: ["a", "b"],
          },
          { id: "a", component: "Column", child: "leaf" },
          { id: "b", component: "Column", child: "leaf" },
          { id: "leaf", component: "Text", text: "Shared" },
        ],
      },
    });
    const diamond = store.getSurface("diamond");
    expect(diamond?.components.get("root")?.["@metadata"]).toEqual({ secret: 1 });
    const projectedDiamond = diamond ? projectA2UISurface(diamond) : null;
    expect(projectedDiamond?.children).toHaveLength(2);
    expect(projectedDiamond?.props["@metadata"]).toBeUndefined();
    expect(projectedDiamond?.props["@accessibility"]).toBeUndefined();
    expect(projectedDiamond?.props["@checks"]).toBeUndefined();

    // Branching DAG exceeding 4096 visits returns null and empty HTML
    const dagComponents: Array<{ id: string; component: string; children?: string[]; text?: string }> = [];
    for (let level = 0; level < 15; level++) {
      const next = `n${level + 1}`;
      dagComponents.push({ id: `n${level}`, component: "Card", children: [next, next] });
    }
    dagComponents.push({ id: "n15", component: "Text", text: "leaf" });
    store.processMessage({ createSurface: { surfaceId: "over_budget", rootId: "n0", components: dagComponents } });
    const overBudget = store.getSurface("over_budget");
    expect(overBudget ? projectA2UISurface(overBudget) : undefined).toBeNull();
    expect(overBudget ? renderA2UISurfaceToHtml(overBudget) : undefined).toBe("");

    // Depth boundary: 64 levels succeeds, 65 levels returns null
    const buildChain = (depth: number) =>
      Array.from({ length: depth }, (_, i) => ({
        id: `d${i}`,
        component: "Column",
        ...(i + 1 < depth ? { child: `d${i + 1}` } : { text: "bottom" }),
      }));
    store.processMessage({ createSurface: { surfaceId: "d64", rootId: "d0", components: buildChain(64) } });
    store.processMessage({ createSurface: { surfaceId: "d65", rootId: "d0", components: buildChain(65) } });
    const s64 = store.getSurface("d64");
    const s65 = store.getSurface("d65");
    expect(s64 ? projectA2UISurface(s64) : null).not.toBeNull();
    expect(s65 ? projectA2UISurface(s65) : undefined).toBeNull();
    expect(s65 ? renderA2UISurfaceToHtml(s65) : undefined).toBe("");

    // Table guards columns with Object.hasOwn
    store.processMessage({
      version: "1.0",
      createSurface: {
        surfaceId: "table_proto",
        components: [
          {
            id: "root",
            component: "Table",
            columns: ["name", "toString", "constructor"],
            rows: [{ name: "RowA" }],
          },
        ],
      },
    });
    const tableSurface = store.getSurface("table_proto");
    expect(tableSurface ? renderA2UISurfaceToHtml(tableSurface) : "").toContain("<td>RowA</td><td></td><td></td>");
  });
});
