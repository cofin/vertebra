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
        detail: { verb: "GET", path: "/items", headers: getHeaders },
      }),
    );
    expect(getHeaders.Authorization).toBe("Bearer test-token-placeholder");
    expect(getHeaders["Content-Type"]).toBeUndefined();

    const postHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { method: "post", path: "http://api.test/items", headers: postHeaders },
      }),
    );
    expect(postHeaders.Authorization).toBe("Bearer test-token-placeholder");
    expect(postHeaders["Content-Type"]).toBe("application/json");

    const multipartDetailHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "/upload", encoding: "multipart/form-data", headers: multipartDetailHeaders },
      }),
    );
    expect(multipartDetailHeaders["Content-Type"]).toBeUndefined();

    const multipartHeaderHeaders: Record<string, string> = { "Content-Type": "multipart/form-data; boundary=abc" };
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "/upload", headers: multipartHeaderHeaders },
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
        detail: { verb: "POST", path: "/upload", headers: eltHeaders, elt: formChildElement },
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

  it("returns dispose() that removes both listeners and handles missing document", () => {
    vi.stubGlobal("document", undefined);
    const noopDispose = initHtmx({ baseURL: "http://api.test" });
    expect(() => noopDispose()).not.toThrow();

    const doc = new EventTarget();
    vi.stubGlobal("document", doc);
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const onError = vi.fn();

    const dispose = initHtmx({
      baseURL: "http://api.test",
      headers: { Authorization: "Bearer test-token-placeholder" },
      onError,
    });

    const activeHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "/items", headers: activeHeaders },
      }),
    );
    expect(activeHeaders.Authorization).toBe("Bearer test-token-placeholder");

    const activeError = { xhr: { status: 500 } };
    doc.dispatchEvent(new CustomEvent("htmx:responseError", { detail: activeError }));
    expect(onError).toHaveBeenCalledTimes(1);
    expect(onError).toHaveBeenCalledWith(activeError);
    expect(errorSpy).toHaveBeenCalledTimes(1);

    dispose();

    const afterDisposeHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "/items", headers: afterDisposeHeaders },
      }),
    );
    expect(afterDisposeHeaders.Authorization).toBeUndefined();
    expect(afterDisposeHeaders["Content-Type"]).toBeUndefined();

    doc.dispatchEvent(new CustomEvent("htmx:responseError", { detail: { xhr: { status: 503 } } }));
    expect(onError).toHaveBeenCalledTimes(1);
    expect(errorSpy).toHaveBeenCalledTimes(1);
  });

  it("omits config.headers when detail.path is missing, non-string, or untrusted", () => {
    const doc = new EventTarget();
    vi.stubGlobal("document", doc);
    vi.stubGlobal("location", { origin: "https://app.test", href: "https://app.test/" });

    initHtmx({
      baseURL: "https://app.test",
      headers: { Authorization: "Bearer test-token-placeholder" },
      trustedOrigins: ["https://partner.test"],
    });

    const missingPathHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", headers: missingPathHeaders },
      }),
    );
    expect(missingPathHeaders.Authorization).toBeUndefined();

    const nonStringPathHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: 42, headers: nonStringPathHeaders },
      }),
    );
    expect(nonStringPathHeaders.Authorization).toBeUndefined();

    const crossOriginHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "https://evil.test/steal", headers: crossOriginHeaders },
      }),
    );
    expect(crossOriginHeaders.Authorization).toBeUndefined();

    const protocolRelativeHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "//evil.test/steal", headers: protocolRelativeHeaders },
      }),
    );
    expect(protocolRelativeHeaders.Authorization).toBeUndefined();

    const trustedPartnerHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "GET", path: "https://partner.test/items", headers: trustedPartnerHeaders },
      }),
    );
    expect(trustedPartnerHeaders.Authorization).toBe("Bearer test-token-placeholder");
  });

  it("defaults Content-Type only for body-bearing verbs without an existing content-type header", () => {
    const doc = new EventTarget();
    vi.stubGlobal("document", doc);

    initHtmx({
      baseURL: "http://api.test",
    });

    for (const verb of ["GET", "HEAD", "OPTIONS", "DELETE", "TRACE"]) {
      const headers: Record<string, string> = {};
      doc.dispatchEvent(
        new CustomEvent("htmx:configRequest", {
          detail: { verb, path: "/items", headers },
        }),
      );
      expect(headers["Content-Type"]).toBeUndefined();
    }

    for (const verb of ["POST", "PUT", "PATCH"]) {
      const headers: Record<string, string> = {};
      doc.dispatchEvent(
        new CustomEvent("htmx:configRequest", {
          detail: { verb, path: "/items", headers },
        }),
      );
      expect(headers["Content-Type"]).toBe("application/json");
    }

    const customLowerCase: Record<string, string> = { "content-type": "text/plain" };
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "/items", headers: customLowerCase },
      }),
    );
    expect(customLowerCase["content-type"]).toBe("text/plain");
    expect(customLowerCase["Content-Type"]).toBeUndefined();
  });

  it("preserves explicit headers case-insensitively, leaves FormData intact, and scopes teardown across installations (t27)", () => {
    const doc = Object.assign(new EventTarget(), {
      URL: "https://app.test/dashboard",
      cookie: "vtb_csrf=csrf-tok",
    });
    vi.stubGlobal("document", doc);
    vi.stubGlobal("location", { origin: "https://app.test", href: "https://app.test/dashboard" });

    const disposeA = initHtmx({
      baseURL: "https://api.test",
      headers: { Authorization: "Bearer default-a", "X-App": "A" },
    });
    const disposeB = initHtmx({
      headers: { "X-Second": "B" },
    });

    // Explicit lowercase authorization is preserved (not overwritten by Authorization)
    const headers: Record<string, string> = { authorization: "Bearer explicit" };
    const formData = new FormData();
    formData.append("name", "ada");
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "items", headers, parameters: formData },
      }),
    );
    expect(headers.authorization).toBe("Bearer explicit");
    expect(headers.Authorization).toBeUndefined();
    expect(headers["X-App"]).toBe("A");
    expect(headers["X-Second"]).toBe("B");
    expect(headers["x-csrf-token"]).toBe("csrf-tok");
    expect(headers["Content-Type"]).toBeUndefined();

    // Scheme-relative path resolves against document URL and is rejected as foreign
    const foreignHeaders: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "POST", path: "//evil.test/steal", headers: foreignHeaders },
      }),
    );
    expect(foreignHeaders.Authorization).toBeUndefined();
    expect(foreignHeaders["x-csrf-token"]).toBeUndefined();

    // Disposing A twice never removes B
    disposeA();
    disposeA();
    const afterA: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "GET", path: "/items", headers: afterA },
      }),
    );
    expect(afterA["X-App"]).toBeUndefined();
    expect(afterA["X-Second"]).toBe("B");

    disposeB();
    const afterB: Record<string, string> = {};
    doc.dispatchEvent(
      new CustomEvent("htmx:configRequest", {
        detail: { verb: "GET", path: "/items", headers: afterB },
      }),
    );
    expect(afterB["X-Second"]).toBeUndefined();
  });

  it("supports Headers instances and ignores array header containers", () => {
    const doc = new EventTarget();
    vi.stubGlobal("document", doc);
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const dispose = initHtmx({ baseURL: "http://api.test", headers: { "X-App": "web" } });

    const headers = new Headers();
    doc.dispatchEvent(new CustomEvent("htmx:configRequest", { detail: { verb: "POST", path: "/items", headers } }));
    expect(headers.get("X-App")).toBe("web");
    expect(headers.get("Content-Type")).toBe("application/json");

    const arrayHeaders: string[] = [];
    expect(() =>
      doc.dispatchEvent(
        new CustomEvent("htmx:configRequest", { detail: { verb: "GET", path: "/items", headers: arrayHeaders } }),
      ),
    ).not.toThrow();
    expect(arrayHeaders).toEqual([]);
    dispose();
  });
});
