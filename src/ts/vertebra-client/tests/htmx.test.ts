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
});
