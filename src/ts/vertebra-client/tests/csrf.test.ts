import { afterEach, describe, expect, it, vi } from "vitest";
import {
  CSRF_SAFE_METHODS,
  createCsrfFetch,
  csrfFetch,
  DEFAULT_CSRF_COOKIE_NAME,
  DEFAULT_CSRF_HEADER_NAME,
  getCsrfToken,
  isSafeMethod,
  isTrustedOrigin,
} from "../src/csrf";
import * as rootExports from "../src/index";
import { jsonResponse } from "./helpers";

function stubBrowserGlobals(options: { cookie?: string; meta?: Record<string, string>; origin?: string }): void {
  const metaMap = options.meta ?? {};
  vi.stubGlobal("document", {
    cookie: options.cookie ?? "",
    querySelector: (selector: string) => {
      const match = /^meta\[name="(.+)"\]$/.exec(selector);
      if (!match?.[1]) {
        return null;
      }
      const unescaped = match[1].replaceAll('\\"', '"').replaceAll("\\\\", "\\");
      const content = metaMap[unescaped];
      if (content === undefined) {
        return null;
      }
      return {
        getAttribute: (name: string) => (name === "content" ? content : null),
      };
    },
  });
  if (options.origin !== undefined) {
    vi.stubGlobal("location", {
      origin: options.origin,
      href: `${options.origin}/dashboard`,
    });
  }
}

describe("CSRF helpers (@vertebra/client/csrf)", () => {
  afterEach(() => {
    delete (globalThis as Record<string, unknown>).__VERTEBRA_CSRF_TOKEN__;
    delete (globalThis as Record<string, unknown>).__CUSTOM_CSRF__;
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("exports canonical defaults and re-exports from root barrel", () => {
    expect(DEFAULT_CSRF_COOKIE_NAME).toBe("vtb_csrf");
    expect(DEFAULT_CSRF_HEADER_NAME).toBe("x-csrf-token");
    expect(Array.from(CSRF_SAFE_METHODS).sort()).toEqual(["GET", "HEAD", "OPTIONS", "TRACE"]);

    expect(rootExports.DEFAULT_CSRF_COOKIE_NAME).toBe(DEFAULT_CSRF_COOKIE_NAME);
    expect(rootExports.DEFAULT_CSRF_HEADER_NAME).toBe(DEFAULT_CSRF_HEADER_NAME);
    expect(rootExports.CSRF_SAFE_METHODS).toBe(CSRF_SAFE_METHODS);
    expect(rootExports.getCsrfToken).toBe(getCsrfToken);
    expect(rootExports.isTrustedOrigin).toBe(isTrustedOrigin);
    expect(rootExports.csrfFetch).toBe(csrfFetch);
    expect(rootExports.createCsrfFetch).toBe(createCsrfFetch);
  });

  describe("getCsrfToken", () => {
    it("is SSR-safe and returns null when document and global fallback are absent", () => {
      expect(typeof document).toBe("undefined");
      expect(getCsrfToken()).toBeNull();
    });

    it("reads exact cookie-name boundary match, decodes URI values, and preserves base64 '=' padding", () => {
      stubBrowserGlobals({
        cookie: "other_vtb_csrf=wrong1; vtb_csrf_extra=wrong2; vtb_csrf=abc%2Bdef%3D%3D; trailing=1",
      });
      expect(getCsrfToken()).toBe("abc+def==");

      stubBrowserGlobals({
        cookie: "session=xyz; vtb_csrf=raw==token",
      });
      expect(getCsrfToken()).toBe("raw==token");
    });

    it("handles malformed percent encoding in cookies without throwing", () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=%E0%A4%A" });
      expect(getCsrfToken()).toBe("%E0%A4%A");
    });

    it("falls back from cookie to meta tag to globalThis in priority order", () => {
      (globalThis as Record<string, unknown>).__VERTEBRA_CSRF_TOKEN__ = "global-token";
      stubBrowserGlobals({
        cookie: "other_vtb_csrf=wrong",
        meta: { "csrf-token": "meta-token" },
      });
      expect(getCsrfToken()).toBe("meta-token");

      stubBrowserGlobals({ cookie: "vtb_csrf=", meta: {} });
      expect(getCsrfToken()).toBe("global-token");

      stubBrowserGlobals({
        cookie: "vtb_csrf=cookie-token",
        meta: { "csrf-token": "meta-token" },
      });
      expect(getCsrfToken()).toBe("cookie-token");
    });

    it("supports custom cookieName, metaName, and globalKey options", () => {
      (globalThis as Record<string, unknown>).__CUSTOM_CSRF__ = "custom-global";
      stubBrowserGlobals({
        cookie: "app_csrf=custom-cookie",
        meta: { "app-csrf-meta": "custom-meta" },
      });

      expect(getCsrfToken({ cookieName: "app_csrf" })).toBe("custom-cookie");
      expect(getCsrfToken({ cookieName: "missing", metaName: "app-csrf-meta" })).toBe("custom-meta");
      expect(getCsrfToken({ cookieName: "missing", metaName: "missing", globalKey: "__CUSTOM_CSRF__" })).toBe(
        "custom-global",
      );
    });
  });

  describe("isTrustedOrigin", () => {
    it("allows single-slash relative URLs even without location and rejects protocol-relative bypasses", () => {
      expect(isTrustedOrigin("/api/users")).toBe(true);
      expect(isTrustedOrigin("/")).toBe(true);
      expect(isTrustedOrigin("")).toBe(false);

      expect(isTrustedOrigin("//evil.example/api")).toBe(false);
      expect(isTrustedOrigin("//evil.example/api", [], "https://app.example")).toBe(false);
      expect(isTrustedOrigin("/\\evil.example/api", [], "https://app.example")).toBe(false);
      expect(isTrustedOrigin("/\t/evil.example/api", [], "https://app.example")).toBe(false);
    });

    it("rejects non-http(s) schemes and URLs containing embedded credentials", () => {
      expect(isTrustedOrigin("javascript:alert(1)", [], "https://app.example")).toBe(false);
      expect(isTrustedOrigin("data:text/html,hi", [], "https://app.example")).toBe(false);
      expect(isTrustedOrigin("ftp://app.example/file", [], "https://app.example")).toBe(false);
      expect(isTrustedOrigin("file:///etc/passwd", [], "https://app.example")).toBe(false);

      expect(isTrustedOrigin("https://user:pass@app.example/api", [], "https://app.example")).toBe(false);
      expect(isTrustedOrigin("https://user@app.example/api", [], "https://app.example")).toBe(false);
      expect(isTrustedOrigin(new URL("https://user:pass@app.example/api"), [], "https://app.example")).toBe(false);
    });

    it("matches exact current origin and normalized trustedOrigins while rejecting malformed entries", () => {
      stubBrowserGlobals({ origin: "https://app.example" });

      expect(isTrustedOrigin("https://app.example/api/v1")).toBe(true);
      expect(isTrustedOrigin(new URL("https://app.example/api/v1"))).toBe(true);
      expect(isTrustedOrigin("https://app.example.evil.com/api")).toBe(false);
      expect(isTrustedOrigin("http://app.example/api")).toBe(false);
      expect(isTrustedOrigin("https://app.example:8443/api")).toBe(false);

      const trusted = [
        "https://API.TRUSTED.EXAMPLE:443/",
        "http://localhost:8000",
        "not-a-url",
        "*.trusted.example",
        "ftp://trusted.example",
        "https://user:pass@trusted.example",
        "https://with-path.example/subpath",
      ];
      expect(isTrustedOrigin("https://api.trusted.example/items", trusted)).toBe(true);
      expect(isTrustedOrigin("http://localhost:8000/items", trusted)).toBe(true);
      expect(isTrustedOrigin("https://sub.trusted.example/items", trusted)).toBe(false);
      expect(isTrustedOrigin("https://trusted.example/items", trusted)).toBe(false);
      expect(isTrustedOrigin("https://with-path.example/subpath", trusted)).toBe(false);
    });
  });

  describe("csrfFetch and createCsrfFetch", () => {
    it("injects CSRF header on unsafe methods to trusted origins and strips Vertebra options", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=secret-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));

      await csrfFetch("/api/items", {
        method: "POST",
        body: JSON.stringify({ name: "widget" }),
        cookieName: "vtb_csrf",
        metaName: "csrf-token",
        globalKey: "__VERTEBRA_CSRF_TOKEN__",
        headerName: "x-csrf-token",
        trustedOrigins: ["https://api.example"],
        safeMethods: CSRF_SAFE_METHODS,
        fetch: fetchMock,
      });

      expect(fetchMock).toHaveBeenCalledTimes(1);
      const [calledInput, calledInit] = fetchMock.mock.calls[0] ?? [];
      expect(calledInput).toBe("/api/items");
      expect(calledInit).toBeDefined();
      const headers = new Headers(calledInit?.headers);
      expect(headers.get("x-csrf-token")).toBe("secret-tok");
      expect(calledInit).not.toHaveProperty("cookieName");
      expect(calledInit).not.toHaveProperty("metaName");
      expect(calledInit).not.toHaveProperty("globalKey");
      expect(calledInit).not.toHaveProperty("headerName");
      expect(calledInit).not.toHaveProperty("token");
      expect(calledInit).not.toHaveProperty("trustedOrigins");
      expect(calledInit).not.toHaveProperty("safeMethods");
      expect(calledInit).not.toHaveProperty("fetch");
    });

    it("does not inject CSRF header on safe methods", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=secret-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));

      for (const method of ["GET", "HEAD", "OPTIONS", "TRACE", "get"]) {
        await csrfFetch("/api/items", { method, fetch: fetchMock });
      }

      expect(fetchMock).toHaveBeenCalledTimes(5);
      for (const call of fetchMock.mock.calls) {
        const headers = new Headers(call[1]?.headers);
        expect(headers.has("x-csrf-token")).toBe(false);
      }
    });

    it("never leaks CSRF tokens to untrusted cross-origin URLs even when token is explicit", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=secret-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));

      await csrfFetch("https://evil.example/exfiltrate", {
        method: "POST",
        token: "explicit-secret",
        fetch: fetchMock,
      });
      await csrfFetch("//evil.example/exfiltrate", {
        method: "DELETE",
        token: "explicit-secret",
        fetch: fetchMock,
      });

      expect(fetchMock).toHaveBeenCalledTimes(2);
      for (const call of fetchMock.mock.calls) {
        const headers = new Headers(call[1]?.headers);
        expect(headers.has("x-csrf-token")).toBe(false);
      }
    });

    it("injects CSRF header for trusted cross-origin targets and preserves caller-supplied header", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=cookie-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));

      await csrfFetch("https://api.partner.example/orders", {
        method: "PUT",
        trustedOrigins: ["https://api.partner.example"],
        fetch: fetchMock,
      });
      const firstHeaders = new Headers(fetchMock.mock.calls[0]?.[1]?.headers);
      expect(firstHeaders.get("x-csrf-token")).toBe("cookie-tok");

      await csrfFetch("/api/orders", {
        method: "PATCH",
        headers: { "X-CSRF-Token": "caller-override" },
        fetch: fetchMock,
      });
      const secondHeaders = new Headers(fetchMock.mock.calls[1]?.[1]?.headers);
      expect(secondHeaders.get("x-csrf-token")).toBe("caller-override");
    });

    it("supports Request inputs and createCsrfFetch defaults with per-call overrides", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=cookie-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));

      const apiFetch = createCsrfFetch({
        headerName: "x-custom-csrf",
        trustedOrigins: ["https://api.example"],
        fetch: fetchMock,
      });

      const req = new Request("https://api.example/items", {
        method: "DELETE",
        headers: { "X-Trace-Id": "trace-1" },
      });
      await apiFetch(req);

      const firstHeaders = new Headers(fetchMock.mock.calls[0]?.[1]?.headers);
      expect(firstHeaders.get("x-custom-csrf")).toBe("cookie-tok");
      expect(firstHeaders.get("x-trace-id")).toBe("trace-1");

      await apiFetch("/items", { method: "POST", token: "override-tok", headerName: "x-override-csrf" });
      const secondHeaders = new Headers(fetchMock.mock.calls[1]?.[1]?.headers);
      expect(secondHeaders.get("x-override-csrf")).toBe("override-tok");
      expect(secondHeaders.has("x-custom-csrf")).toBe(false);
    });

    it("attaches CSRF header when called with a POST Request and no second init argument", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=no-init-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));
      vi.stubGlobal("fetch", fetchMock);

      const postReq = new Request("https://app.example/api/items", {
        method: "POST",
        headers: { "X-Existing": "kept" },
      });
      await csrfFetch(postReq);

      expect(fetchMock).toHaveBeenCalledTimes(1);
      const [calledInput, calledInit] = fetchMock.mock.calls[0] ?? [];
      expect(calledInput).toBe(postReq);
      expect(calledInit).toBeDefined();
      const headers = new Headers(calledInit?.headers);
      expect(headers.get("x-csrf-token")).toBe("no-init-tok");
      expect(headers.get("x-existing")).toBe("kept");

      const getReq = new Request("https://app.example/api/items", { method: "GET" });
      await csrfFetch(getReq);
      expect(fetchMock).toHaveBeenCalledTimes(2);
      expect(fetchMock.mock.calls[1]).toEqual([getReq]);
    });

    it("exports isSafeMethod for shared case-insensitive safe HTTP method checks", () => {
      expect(isSafeMethod("get")).toBe(true);
      expect(isSafeMethod("OPTIONS")).toBe(true);
      expect(isSafeMethod("POST")).toBe(false);
      expect(isSafeMethod("post", ["post"])).toBe(true);
    });
  });
});
