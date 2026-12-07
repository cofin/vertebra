import { afterEach, describe, expect, it, vi } from "vitest";
import { initHtmx } from "../src/htmx/index";
import { routeUrl } from "../src/router";
import { routes } from "./helpers";

describe("HTMX adapter", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("scopes headers and Content-Type for GET, JSON POST, multipart/form-data, and malformed events", () => {
    const doc = new EventTarget();
    vi.stubGlobal("document", doc);
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => undefined);

    initHtmx({
      baseURL: "http://api.test",
      headers: { Authorization: "Bearer test-token-placeholder" },
    });

    const getHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "GET", headers: getHeaders },
      }),
    );
    expect(getHeaders.Authorization).toBe("Bearer test-token-placeholder");
    expect(getHeaders["Content-Type"]).toBeUndefined();

    const postHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { method: "post", headers: postHeaders },
      }),
    );
    expect(postHeaders.Authorization).toBe("Bearer test-token-placeholder");
    expect(postHeaders["Content-Type"]).toBe("application/json");

    const multipartDetailHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", encoding: "multipart/form-data", headers: multipartDetailHeaders },
      }),
    );
    expect(multipartDetailHeaders["Content-Type"]).toBeUndefined();

    const multipartHeaderHeaders: Record<string, string> = { "Content-Type": "multipart/form-data; boundary=abc" };
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", headers: multipartHeaderHeaders },
      }),
    );
    expect(multipartHeaderHeaders["Content-Type"]).toBe("multipart/form-data; boundary=abc");

    const formAncestor = {
      getAttribute: (attr: string) => (attr === "hx-encoding" ? "multipart/form-data" : null),
    };
    const formChildElement = {
      getAttribute: () => null,
      closest: (selector: string) => (selector.includes("hx-encoding") ? formAncestor : null),
    };
    const eltHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", headers: eltHeaders, elt: formChildElement },
      }),
    );
    expect(eltHeaders.Authorization).toBe("Bearer test-token-placeholder");
    expect(eltHeaders["Content-Type"]).toBeUndefined();

    expect(() => doc.dispatchEvent(new Event("htmx:configRequest"))).not.toThrow();
    expect(() => doc.dispatchEvent(new CustomEvent("htmx:configRequest", { detail: null }))).not.toThrow();
    expect(() =>
      doc.dispatchEvent(new CustomEvent("htmx:configRequest", { detail: { verb: "POST", headers: null } })),
    ).not.toThrow();
    expect(() => doc.dispatchEvent(new Event("htmx:responseError"))).not.toThrow();
    expect(errorSpy).not.toHaveBeenCalled();

    const failureDetail = { xhr: { status: 502 }, pathInfo: { requestPath: routeUrl(routes, "users.create") } };
    doc.dispatchEvent(new CustomEvent("htmx:responseError", { detail: failureDetail }));
    expect(errorSpy).toHaveBeenCalledTimes(1);
    expect(errorSpy).toHaveBeenCalledWith("[vertebra:htmx] request failed:", failureDetail);
  });

  it("auto-injects CSRF headers on trusted unsafe HTMX requests and never leaks cross-origin", () => {
    const doc = Object.assign(new EventTarget(), {
      cookie: "vtb_csrf=htmx-csrf-token",
    });
    vi.stubGlobal("document", doc);
    vi.stubGlobal("location", { origin: "https://app.test", href: "https://app.test/" });

    initHtmx({
      baseURL: "https://app.test",
      csrf: { trustedOrigins: ["https://api.test"] },
    });

    const postSameOrigin: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "/users", headers: postSameOrigin },
      }),
    );
    expect(postSameOrigin["x-csrf-token"]).toBe("htmx-csrf-token");

    const deleteTrusted: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "DELETE", path: "https://api.test/users/1", headers: deleteTrusted },
      }),
    );
    expect(deleteTrusted["x-csrf-token"]).toBe("htmx-csrf-token");

    const getSafe: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "GET", path: "/users", headers: getSafe },
      }),
    );
    expect(getSafe["x-csrf-token"]).toBeUndefined();

    const postUntrusted: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "https://evil.test/steal", headers: postUntrusted },
      }),
    );
    expect(postUntrusted["x-csrf-token"]).toBeUndefined();

    const postProtocolRelative: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "//evil.test/steal", headers: postProtocolRelative },
      }),
    );
    expect(postProtocolRelative["x-csrf-token"]).toBeUndefined();

    const existingHeader: Record<string, string> = { "X-CSRF-Token": "existing-token" };
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "PATCH", path: "/users/1", headers: existingHeader },
      }),
    );
    expect(existingHeader["X-CSRF-Token"]).toBe("existing-token");
    expect(existingHeader["x-csrf-token"]).toBeUndefined();
  });

  it("supports disabling HTMX CSRF auto-injection with csrf: false and custom header names", () => {
    const disabledDoc = Object.assign(new EventTarget(), {
      cookie: "vtb_csrf=htmx-csrf-token",
    });
    vi.stubGlobal("document", disabledDoc);

    initHtmx({
      baseURL: "https://app.test",
      csrf: false,
    });

    const disabledHeaders: Record<string, string> = {};
    disabledDoc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "/users", headers: disabledHeaders },
      }),
    );
    expect(disabledHeaders["x-csrf-token"]).toBeUndefined();

    const customDoc = Object.assign(new EventTarget(), {
      cookie: "custom_csrf=custom-tok",
    });
    vi.stubGlobal("document", customDoc);

    initHtmx({
      baseURL: "https://app.test",
      csrf: { cookieName: "custom_csrf", headerName: "X-Custom-CSRF" },
    });

    const customHeaders: Record<string, string> = {};
    customDoc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "PUT", path: "/users/1", headers: customHeaders },
      }),
    );
    expect(customHeaders["X-Custom-CSRF"]).toBe("custom-tok");

    const customSafeDoc = Object.assign(new EventTarget(), {
      cookie: "vtb_csrf=htmx-csrf-token",
    });
    vi.stubGlobal("document", customSafeDoc);

    initHtmx({
      baseURL: "https://app.test",
      csrf: { safeMethods: ["get", "post"] },
    });

    const skippedPostHeaders: Record<string, string> = {};
    customSafeDoc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "post", path: "/users", headers: skippedPostHeaders },
      }),
    );
    expect(skippedPostHeaders["x-csrf-token"]).toBeUndefined();
  });
});
