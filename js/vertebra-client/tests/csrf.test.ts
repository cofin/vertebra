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
import { abortableDelay, combineSignals, raceWithAbort } from "../src/internal/abort";
import { createSyntheticAbortController, jsonResponse } from "./helpers";

function createForeignUrl(href: string): URL {
  const parsed = new URL(href);
  return {
    href: parsed.href,
    protocol: parsed.protocol,
    origin: parsed.origin,
    username: parsed.username,
    password: parsed.password,
    [Symbol.toStringTag]: "URL",
  } as unknown as URL;
}

function createForeignHeaders(entries: Array<[string, string]>, mode: "forEach" | "entries" = "forEach"): Headers {
  if (mode === "entries") {
    return {
      entries: () => entries[Symbol.iterator](),
    } as unknown as Headers;
  }
  return {
    forEach(cb: (value: string, key: string) => void) {
      for (const [key, value] of entries) {
        cb(value, key);
      }
    },
  } as unknown as Headers;
}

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
    expect(Array.from(CSRF_SAFE_METHODS).sort()).toEqual(["GET", "HEAD", "OPTIONS", "QUERY", "TRACE"]);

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

    it("does not inject CSRF header on QUERY or query requests even with a body and token present", async () => {
      (globalThis as Record<string, unknown>).__VERTEBRA_CSRF_TOKEN__ = "global-tok";
      stubBrowserGlobals({ cookie: "vtb_csrf=secret-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));

      await csrfFetch("/search", {
        method: "QUERY",
        body: JSON.stringify({ q: "x" }),
        fetch: fetchMock,
      });
      await csrfFetch("/search", {
        method: "query",
        fetch: fetchMock,
      });

      expect(fetchMock).toHaveBeenCalledTimes(2);
      for (const call of fetchMock.mock.calls) {
        const headers = new Headers(call[1]?.headers);
        expect(headers.has("x-csrf-token")).toBe(false);
      }

      for (const unsafeMethod of ["POST", "PUT", "PATCH", "DELETE"]) {
        await csrfFetch("/search", { method: unsafeMethod, fetch: fetchMock });
      }
      expect(fetchMock).toHaveBeenCalledTimes(6);
      for (const call of fetchMock.mock.calls.slice(2)) {
        const headers = new Headers(call[1]?.headers);
        expect(headers.get("x-csrf-token")).toBe("secret-tok");
      }
    });

    it("exports isSafeMethod for shared case-insensitive safe HTTP method checks", () => {
      expect(isSafeMethod("get")).toBe(true);
      expect(isSafeMethod("OPTIONS")).toBe(true);
      expect(isSafeMethod("QUERY")).toBe(true);
      expect(isSafeMethod("query")).toBe(true);
      expect(isSafeMethod("POST")).toBe(false);
      expect(isSafeMethod("post", ["post"])).toBe(true);
    });

    it("normalizes foreign Request-like objects against native fetch while preserving method, headers, body, and CSRF boundaries", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=foreign-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));
      vi.stubGlobal("fetch", fetchMock);

      const trustedReq = {
        url: "https://app.example/api/items",
        method: "POST",
        headers: createForeignHeaders([
          ["content-type", "application/json"],
          ["x-trace", "t-1"],
        ]),
        body: '{"name":"widget"}',
      } as unknown as Request;
      expect(trustedReq instanceof Request).toBe(false);

      await csrfFetch(trustedReq);
      expect(fetchMock).toHaveBeenCalledTimes(1);
      const [firstInput, firstInit] = fetchMock.mock.calls[0] ?? [];
      expect(firstInput).toBe("https://app.example/api/items");
      expect(firstInit?.method).toBe("POST");
      expect(firstInit?.body).toBe('{"name":"widget"}');
      const firstHeaders = new Headers(firstInit?.headers);
      expect(firstHeaders.get("x-csrf-token")).toBe("foreign-tok");
      expect(firstHeaders.get("content-type")).toBe("application/json");
      expect(firstHeaders.get("x-trace")).toBe("t-1");

      const encodedPayload = new TextEncoder().encode("binary-body");
      const arrayBufferReq = {
        url: "https://app.example/api/upload",
        method: "PUT",
        headers: createForeignHeaders([["x-mode", "entries"]], "entries"),
        arrayBuffer: async () => encodedPayload.buffer.slice(0),
      } as unknown as Request;
      await csrfFetch(arrayBufferReq);
      expect(fetchMock).toHaveBeenCalledTimes(2);
      const [secondInput, secondInit] = fetchMock.mock.calls[1] ?? [];
      expect(secondInput).toBe("https://app.example/api/upload");
      expect(secondInit?.method).toBe("PUT");
      expect(new TextDecoder().decode(secondInit?.body as ArrayBuffer)).toBe("binary-body");
      const secondHeaders = new Headers(secondInit?.headers);
      expect(secondHeaders.get("x-csrf-token")).toBe("foreign-tok");
      expect(secondHeaders.get("x-mode")).toBe("entries");

      const untrustedReq = {
        url: "https://evil.example/exfiltrate",
        method: "POST",
        headers: createForeignHeaders([["x-custom", "keep"]]),
        body: "payload",
      } as unknown as Request;
      await csrfFetch(untrustedReq, { token: "explicit-secret" });
      expect(fetchMock).toHaveBeenCalledTimes(3);
      const [thirdInput, thirdInit] = fetchMock.mock.calls[2] ?? [];
      expect(thirdInput).toBe("https://evil.example/exfiltrate");
      expect(thirdInit?.method).toBe("POST");
      expect(thirdInit?.body).toBe("payload");
      const thirdHeaders = new Headers(thirdInit?.headers);
      expect(thirdHeaders.get("x-custom")).toBe("keep");
      expect(thirdHeaders.has("x-csrf-token")).toBe(false);

      const getForeignReq = {
        url: "https://app.example/api/items",
        method: "GET",
        headers: createForeignHeaders([["accept", "application/json"]]),
        body: "ignored-on-get",
      } as unknown as Request;
      await csrfFetch(getForeignReq);
      expect(fetchMock).toHaveBeenCalledTimes(4);
      const [fourthInput, fourthInit] = fetchMock.mock.calls[3] ?? [];
      expect(fourthInput).toBe("https://app.example/api/items");
      expect(fourthInit?.method).toBe("GET");
      expect(fourthInit?.body).toBeUndefined();
      const fourthHeaders = new Headers(fourthInit?.headers);
      expect(fourthHeaders.get("accept")).toBe("application/json");
      expect(fourthHeaders.has("x-csrf-token")).toBe(false);
    });

    it("normalizes foreign URL-like objects for isTrustedOrigin and native csrfFetch without cross-origin leakage", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=url-tok", origin: "https://app.example" });
      const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));
      vi.stubGlobal("fetch", fetchMock);

      const trustedUrl = createForeignUrl("https://app.example/api/orders");
      const untrustedUrl = createForeignUrl("https://evil.example/api/orders");
      expect(trustedUrl instanceof URL).toBe(false);
      expect(isTrustedOrigin(trustedUrl)).toBe(true);
      expect(isTrustedOrigin(untrustedUrl)).toBe(false);

      await csrfFetch(trustedUrl, { method: "POST" });
      expect(fetchMock).toHaveBeenCalledTimes(1);
      expect(fetchMock.mock.calls[0]?.[0]).toBe("https://app.example/api/orders");
      expect(new Headers(fetchMock.mock.calls[0]?.[1]?.headers).get("x-csrf-token")).toBe("url-tok");

      await csrfFetch(untrustedUrl, { method: "POST", token: "explicit-secret" });
      expect(fetchMock).toHaveBeenCalledTimes(2);
      expect(fetchMock.mock.calls[1]?.[0]).toBe("https://evil.example/api/orders");
      expect(new Headers(fetchMock.mock.calls[1]?.[1]?.headers).has("x-csrf-token")).toBe(false);
    });

    it("handles synthetic non-instanceof AbortSignal in native csrfFetch and preserves init.signal on custom fetch", async () => {
      stubBrowserGlobals({ cookie: "vtb_csrf=sig-tok", origin: "https://app.example" });
      const nativeFetchMock = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));
      vi.stubGlobal("fetch", nativeFetchMock);

      const preAborted = createSyntheticAbortController();
      preAborted.abort(new Error("already aborted"));
      await expect(csrfFetch("/api/items", { method: "POST", signal: preAborted.signal })).rejects.toThrow(
        "already aborted",
      );
      expect(nativeFetchMock).toHaveBeenCalledTimes(0);

      const preAbortedDefault = createSyntheticAbortController();
      preAbortedDefault.abort();
      await expect(csrfFetch("/api/items", { method: "POST", signal: preAbortedDefault.signal })).rejects.toThrow(
        "The operation was aborted",
      );
      expect(nativeFetchMock).toHaveBeenCalledTimes(0);

      const okCtrl = createSyntheticAbortController();
      await csrfFetch("/api/items", { method: "POST", signal: okCtrl.signal });
      expect(nativeFetchMock).toHaveBeenCalledTimes(1);
      expect(nativeFetchMock.mock.calls[0]?.[1]?.signal).toBeUndefined();
      expect(okCtrl.activeListeners()).toBe(0);

      const inFlightCtrl = createSyntheticAbortController();
      nativeFetchMock.mockImplementationOnce(() => new Promise<Response>(() => undefined));
      const pending = csrfFetch("/api/slow", { method: "POST", signal: inFlightCtrl.signal });
      await vi.waitFor(() => expect(inFlightCtrl.activeListeners()).toBe(1));
      inFlightCtrl.abort(new Error("aborted in flight"));
      await expect(pending).rejects.toThrow("aborted in flight");
      expect(inFlightCtrl.activeListeners()).toBe(0);

      const customSignalCtrl = createSyntheticAbortController();
      const customFetch = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));
      await csrfFetch("/api/custom", {
        method: "POST",
        signal: customSignalCtrl.signal,
        fetch: customFetch,
      });
      expect(customFetch).toHaveBeenCalledTimes(1);
      expect(customFetch.mock.calls[0]?.[1]?.signal).toBe(customSignalCtrl.signal);
    });
  });
});

describe("cross-realm cancellation", () => {
  it.each(["primary", "secondary"])("does not attach listeners if %s already aborted", (first) => {
    const primary = createSyntheticAbortController();
    const secondary = createSyntheticAbortController();
    const reason = new Error("cancelled");
    const [aborted, other] = first === "primary" ? [primary, secondary] : [secondary, primary];
    aborted.abort(reason);
    const attach = vi.spyOn(other.signal, "addEventListener");
    const combined = combineSignals(primary.signal, secondary.signal);
    expect(combined.signal.aborted).toBe(true);
    expect(combined.signal.reason).toBe(reason);
    expect(attach).not.toHaveBeenCalled();
  });

  it("forwards the first abort and releases both sources", () => {
    const primary = createSyntheticAbortController();
    const secondary = createSyntheticAbortController();
    const { signal, cleanup } = combineSignals(primary.signal, secondary.signal);
    expect([primary.activeListeners(), secondary.activeListeners()]).toEqual([1, 1]);
    secondary.abort("stopped");
    expect(signal.reason).toBe("stopped");
    cleanup?.();
    expect([primary.activeListeners(), secondary.activeListeners()]).toEqual([0, 0]);
  });

  it("cancels a delay, observes late failures and removes listeners", async () => {
    const source = createSyntheticAbortController();
    const reason = new Error("cancelled");
    const delay = abortableDelay(60_000, source.signal);
    expect(source.activeListeners()).toBe(1);
    source.abort(reason);
    await expect(delay).rejects.toBe(reason);
    expect(source.activeListeners()).toBe(0);
    await expect(raceWithAbort(Promise.reject(new Error("late")), source.signal)).rejects.toBe(reason);
    await expect(abortableDelay(0)).resolves.toBeUndefined();
  });

  it("preserves Request options across native and custom fetch, enforces currentOrigin, redirect error, and rejects consumed requests", async () => {
    const customFetch = vi.fn<typeof fetch>().mockResolvedValue(jsonResponse({ ok: true }));
    const foreignReq = {
      url: "https://app.example/api/submit",
      method: "POST",
      headers: new Headers({ "x-custom": "1" }),
      body: "hello",
      bodyUsed: false,
      credentials: "include",
      mode: "cors",
      cache: "no-store",
      redirect: "follow",
      referrer: "https://app.example/page",
      referrerPolicy: "strict-origin",
      integrity: "sha256-abc",
      keepalive: true,
    } as unknown as Request;

    await csrfFetch(foreignReq, {
      token: "tok-1",
      currentOrigin: "https://app.example",
      fetch: customFetch,
    });
    expect(customFetch).toHaveBeenCalledTimes(1);
    const [target, init] = customFetch.mock.calls[0] ?? [];
    expect(target).toBe("https://app.example/api/submit");
    expect(init?.credentials).toBe("include");
    expect(init?.mode).toBe("cors");
    expect(init?.cache).toBe("no-store");
    expect(init?.redirect).toBe("error");
    expect(init?.referrer).toBe("https://app.example/page");
    expect(init?.referrerPolicy).toBe("strict-origin");
    expect(init?.integrity).toBe("sha256-abc");
    expect(init?.keepalive).toBe(true);
    expect(new Headers(init?.headers).get("x-csrf-token")).toBe("tok-1");

    await csrfFetch(foreignReq, {
      token: "tok-1",
      currentOrigin: "https://app.example",
      redirect: "manual",
      fetch: customFetch,
    });
    expect(customFetch.mock.calls[1]?.[1]?.redirect).toBe("manual");

    const usedReq = { ...foreignReq, bodyUsed: true } as unknown as Request;
    await expect(
      csrfFetch(usedReq, { token: "tok-1", currentOrigin: "https://app.example", fetch: customFetch }),
    ).rejects.toThrow(TypeError);
  });

  it("returns null when reading document.cookie throws in a restricted context", () => {
    const fakeDoc = {};
    Object.defineProperty(fakeDoc, "cookie", {
      get() {
        throw new DOMException("Access denied", "SecurityError");
      },
    });
    vi.stubGlobal("document", fakeDoc);
    expect(getCsrfToken()).toBeNull();
  });
});
