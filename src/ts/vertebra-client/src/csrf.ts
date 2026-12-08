/** Default CSRF cookie name matching Vertebra's server-side `CSRFConfig.cookie_name`. */
export const DEFAULT_CSRF_COOKIE_NAME = "vtb_csrf";

/** Default CSRF request header name matching Vertebra's server-side `CSRFConfig.header_name`. */
export const DEFAULT_CSRF_HEADER_NAME = "x-csrf-token";

/** HTTP methods considered safe under RFC 9110 that never carry an auto-injected CSRF header. */
export const CSRF_SAFE_METHODS: ReadonlySet<string> = new Set(["GET", "HEAD", "OPTIONS", "TRACE"]);

const DEFAULT_CSRF_META_NAME = "csrf-token";
const DEFAULT_CSRF_GLOBAL_KEY = "__VERTEBRA_CSRF_TOKEN__";

/** Options controlling how {@link getCsrfToken} discovers a CSRF token in browser environments. */
export interface CsrfTokenOptions {
  /** Cookie name storing the CSRF token. Defaults to {@link DEFAULT_CSRF_COOKIE_NAME}. */
  readonly cookieName?: string;
  /** `<meta name="...">` fallback attribute name. Defaults to `"csrf-token"`. */
  readonly metaName?: string;
  /** `globalThis` property fallback key. Defaults to `"__VERTEBRA_CSRF_TOKEN__"`. */
  readonly globalKey?: string;
}

/** Options controlling {@link csrfFetch} and {@link createCsrfFetch} header injection. */
export interface CsrfFetchOptions extends CsrfTokenOptions {
  /** Header name injected with the CSRF token. Defaults to {@link DEFAULT_CSRF_HEADER_NAME}. */
  readonly headerName?: string;
  /** Explicit CSRF token overriding cookie/meta/global discovery. */
  readonly token?: string | null;
  /** Additional exact HTTP(S) origins permitted to receive the CSRF header. */
  readonly trustedOrigins?: readonly string[];
  /** HTTP methods treated as safe (case-insensitive). Defaults to {@link CSRF_SAFE_METHODS}. */
  readonly safeMethods?: ReadonlySet<string> | readonly string[];
  /** Custom `fetch` implementation. Defaults to `globalThis.fetch`. */
  readonly fetch?: typeof globalThis.fetch;
}

/** Extended `RequestInit` accepted by {@link csrfFetch} and {@link createCsrfFetch}. */
export type CsrfRequestInit = RequestInit & CsrfFetchOptions;

/** Pre-configured fetch function returned by {@link createCsrfFetch}. */
export type CsrfFetch = (input: RequestInfo | URL, init?: CsrfRequestInit) => Promise<Response>;

function decodeCookieValue(rawValue: string): string {
  try {
    return decodeURIComponent(rawValue);
  } catch {
    return rawValue;
  }
}

function readCsrfCookie(cookieName: string): string | null {
  if (cookieName === "" || typeof document === "undefined" || typeof document.cookie !== "string") {
    return null;
  }
  const segments = document.cookie.split(";");
  for (const segment of segments) {
    const trimmed = segment.trim();
    const separatorIndex = trimmed.indexOf("=");
    if (separatorIndex <= 0) {
      continue;
    }
    const name = trimmed.slice(0, separatorIndex).trim();
    if (name !== cookieName) {
      continue;
    }
    const rawValue = trimmed.slice(separatorIndex + 1).trim();
    if (rawValue === "") {
      continue;
    }
    const decoded = decodeCookieValue(rawValue);
    if (decoded !== "") {
      return decoded;
    }
  }
  return null;
}

function escapeCssAttributeValue(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll('"', '\\"');
}

function readCsrfMeta(metaName: string): string | null {
  if (metaName === "" || typeof document === "undefined" || typeof document.querySelector !== "function") {
    return null;
  }
  const element = document.querySelector(`meta[name="${escapeCssAttributeValue(metaName)}"]`);
  if (element === null || typeof element !== "object") {
    return null;
  }
  const rawContent =
    typeof element.getAttribute === "function"
      ? element.getAttribute("content")
      : "content" in element && typeof (element as { content?: unknown }).content === "string"
        ? (element as { content: string }).content
        : null;
  if (typeof rawContent !== "string") {
    return null;
  }
  const trimmed = rawContent.trim();
  return trimmed.length > 0 ? trimmed : null;
}

function readCsrfGlobal(globalKey: string): string | null {
  if (globalKey === "") {
    return null;
  }
  const candidate = (globalThis as Record<string, unknown>)[globalKey];
  if (typeof candidate !== "string") {
    return null;
  }
  const trimmed = candidate.trim();
  return trimmed.length > 0 ? trimmed : null;
}

/**
 * Discover the active CSRF token in browser environments without throwing under SSR.
 *
 * Resolution order:
 * 1. Exact cookie match in `document.cookie` (URI-decoded)
 * 2. `<meta name="csrf-token" content="...">`
 * 3. `globalThis.__VERTEBRA_CSRF_TOKEN__`
 */
export function getCsrfToken(options?: CsrfTokenOptions): string | null {
  const cookieName = options?.cookieName ?? DEFAULT_CSRF_COOKIE_NAME;
  const metaName = options?.metaName ?? DEFAULT_CSRF_META_NAME;
  const globalKey = options?.globalKey ?? DEFAULT_CSRF_GLOBAL_KEY;

  return readCsrfCookie(cookieName) ?? readCsrfMeta(metaName) ?? readCsrfGlobal(globalKey);
}

function isHttpProtocol(protocol: string): boolean {
  return protocol === "http:" || protocol === "https:";
}

function hasCredentials(url: URL): boolean {
  return url.username !== "" || url.password !== "";
}

function normalizeHttpOrigin(value: string, allowPath = false): string | null {
  const trimmed = value.trim();
  if (trimmed === "" || trimmed === "null") {
    return null;
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return null;
  }
  if (!isHttpProtocol(parsed.protocol) || hasCredentials(parsed)) {
    return null;
  }
  if (!allowPath && (parsed.pathname !== "/" || parsed.search !== "" || parsed.hash !== "")) {
    return null;
  }
  return parsed.origin === "null" ? null : parsed.origin;
}

function resolveCurrentOrigin(currentOrigin?: string): string | null {
  if (currentOrigin !== undefined) {
    return normalizeHttpOrigin(currentOrigin);
  }
  if (typeof globalThis.location !== "object" || globalThis.location === null) {
    return null;
  }
  const locationOrigin = globalThis.location.origin;
  if (typeof locationOrigin === "string" && locationOrigin !== "" && locationOrigin !== "null") {
    return normalizeHttpOrigin(locationOrigin);
  }
  const locationHref = globalThis.location.href;
  if (typeof locationHref === "string" && locationHref !== "") {
    return normalizeHttpOrigin(locationHref, true);
  }
  return null;
}

function isSingleSlashRelative(raw: string): boolean {
  const stripped = raw.replace(/[\t\r\n]/g, "");
  return stripped.startsWith("/") && !stripped.startsWith("//") && !stripped.startsWith("/\\");
}

function parseTargetUrl(target: string | URL, resolvedCurrentOrigin: string | null): URL | null {
  if (target instanceof URL) {
    return target;
  }
  try {
    return resolvedCurrentOrigin !== null ? new URL(target, resolvedCurrentOrigin) : new URL(target);
  } catch {
    return null;
  }
}

function matchesTrustedOrigin(origin: string, trustedOrigins?: readonly string[]): boolean {
  if (!trustedOrigins || trustedOrigins.length === 0) {
    return false;
  }
  for (const candidate of trustedOrigins) {
    const normalized = normalizeHttpOrigin(candidate);
    if (normalized !== null && normalized === origin) {
      return true;
    }
  }
  return false;
}

/**
 * Return `true` only when `target` is safe to receive a CSRF token.
 *
 * Single-slash relative URLs (excluding `//` and `/\`) are always treated as same-origin.
 * Absolute and protocol-relative targets must use `http:` or `https:`, contain no embedded
 * credentials, and match either the current origin or a valid normalized entry in `trustedOrigins`.
 */
export function isTrustedOrigin(
  target: string | URL,
  trustedOrigins?: readonly string[],
  currentOrigin?: string,
): boolean {
  if (typeof target === "string") {
    const trimmed = target.trim();
    if (trimmed === "") {
      return false;
    }
    if (isSingleSlashRelative(trimmed)) {
      return true;
    }
  }

  const resolvedCurrentOrigin = resolveCurrentOrigin(currentOrigin);
  const parsed = parseTargetUrl(target, resolvedCurrentOrigin);
  if (parsed === null || !isHttpProtocol(parsed.protocol) || hasCredentials(parsed)) {
    return false;
  }
  if (parsed.origin === "null") {
    return false;
  }
  if (resolvedCurrentOrigin !== null && parsed.origin === resolvedCurrentOrigin) {
    return true;
  }
  return matchesTrustedOrigin(parsed.origin, trustedOrigins);
}

/** Return `true` when `method` is considered safe (case-insensitive) and does not require a CSRF header. */
export function isSafeMethod(method: string, safeMethods?: ReadonlySet<string> | readonly string[]): boolean {
  const upper = method.toUpperCase();
  if (safeMethods === undefined) {
    return CSRF_SAFE_METHODS.has(upper);
  }
  for (const allowed of safeMethods) {
    if (allowed.toUpperCase() === upper) {
      return true;
    }
  }
  return false;
}

function resolveRequestTargetAndMethod(
  input: RequestInfo | URL,
  methodOverride?: string,
): { readonly target: string | URL; readonly method: string } {
  if (typeof Request !== "undefined" && input instanceof Request) {
    return {
      target: input.url,
      method: (methodOverride ?? input.method ?? "GET").toUpperCase(),
    };
  }
  return {
    target: input as string | URL,
    method: (methodOverride ?? "GET").toUpperCase(),
  };
}

function resolveInitialHeaders(input: RequestInfo | URL, initHeaders?: HeadersInit): Headers {
  if (initHeaders !== undefined) {
    return new Headers(initHeaders);
  }
  if (typeof Request !== "undefined" && input instanceof Request) {
    return new Headers(input.headers);
  }
  return new Headers();
}

/**
 * `fetch` wrapper that automatically injects Vertebra's CSRF header on unsafe HTTP methods
 * targeting the current origin or an explicitly trusted origin.
 *
 * Never sends CSRF tokens to untrusted cross-origin URLs and strips all Vertebra-specific
 * CSRF options before invoking the underlying `fetch` implementation.
 */
export async function csrfFetch(input: RequestInfo | URL, init?: CsrfRequestInit): Promise<Response> {
  const {
    cookieName,
    metaName,
    globalKey,
    headerName = DEFAULT_CSRF_HEADER_NAME,
    token: explicitToken,
    trustedOrigins,
    safeMethods,
    fetch: customFetch,
    ...requestInit
  } = init ?? {};

  const fetchImpl = customFetch ?? globalThis.fetch;
  if (typeof fetchImpl !== "function") {
    throw new Error("Global fetch is not available; pass a custom fetch implementation in options.");
  }

  const { target, method } = resolveRequestTargetAndMethod(input, requestInit.method);
  let injectedHeader = false;
  if (!isSafeMethod(method, safeMethods) && isTrustedOrigin(target, trustedOrigins)) {
    const headers = resolveInitialHeaders(input, requestInit.headers);
    if (!headers.has(headerName)) {
      const resolvedToken =
        explicitToken !== undefined ? explicitToken : getCsrfToken({ cookieName, metaName, globalKey });
      if (resolvedToken !== null && resolvedToken !== "") {
        headers.set(headerName, resolvedToken);
        requestInit.headers = headers;
        injectedHeader = true;
      }
    }
  }

  return init === undefined && !injectedHeader ? fetchImpl(input) : fetchImpl(input, requestInit);
}

/**
 * Create a pre-configured {@link csrfFetch} wrapper with default CSRF options.
 * Per-request options passed to the returned function override the defaults.
 */
export function createCsrfFetch(defaults?: CsrfFetchOptions): CsrfFetch {
  return (input: RequestInfo | URL, init?: CsrfRequestInit): Promise<Response> => {
    if (defaults === undefined) {
      return csrfFetch(input, init);
    }
    return csrfFetch(input, { ...defaults, ...init });
  };
}
