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

function isUrlLike(value: unknown): value is URL {
  if (typeof URL !== "undefined" && value instanceof URL) {
    return true;
  }
  if (typeof value !== "object" || value === null) {
    return false;
  }
  if (Object.prototype.toString.call(value) !== "[object URL]") {
    return false;
  }
  const candidate = value as { href?: unknown; protocol?: unknown };
  return typeof candidate.href === "string" && typeof candidate.protocol === "string";
}

function isRequestLike(value: unknown): value is Request {
  if (typeof Request !== "undefined" && value instanceof Request) {
    return true;
  }
  if (typeof value !== "object" || value === null || isUrlLike(value)) {
    return false;
  }
  const candidate = value as { url?: unknown; method?: unknown };
  return typeof candidate.url === "string" && typeof candidate.method === "string" && "headers" in value;
}

function copyHeaders(source: unknown): Headers {
  if (source === undefined || source === null) {
    return new Headers();
  }
  if (typeof Headers !== "undefined" && source instanceof Headers) {
    return new Headers(source);
  }
  if (Array.isArray(source)) {
    return new Headers(source as [string, string][]);
  }
  if (typeof source === "object") {
    const headersLike = source as {
      forEach?: (cb: (value: string, key: string) => void) => void;
      entries?: () => Iterable<[string, string]>;
    };
    if (typeof headersLike.forEach === "function") {
      const copied = new Headers();
      headersLike.forEach((value, key) => {
        copied.append(key, value);
      });
      return copied;
    }
    if (typeof headersLike.entries === "function") {
      const copied = new Headers();
      for (const [key, value] of headersLike.entries()) {
        copied.append(key, value);
      }
      return copied;
    }
    return new Headers(source as Record<string, string>);
  }
  return new Headers();
}

function parseTargetUrl(target: string | URL, resolvedCurrentOrigin: string | null): URL | null {
  if (typeof URL !== "undefined" && target instanceof URL) {
    return target;
  }
  if (isUrlLike(target)) {
    try {
      return new URL(target.href);
    } catch {
      return null;
    }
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
  if (isRequestLike(input)) {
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
    return copyHeaders(initHeaders);
  }
  if (isRequestLike(input)) {
    return copyHeaders(input.headers);
  }
  return new Headers();
}

type NativeAbortSignalCtor = abstract new (...args: never[]) => unknown;
let cachedNativeSignalCtor: NativeAbortSignalCtor | null | undefined;

function isNativeAbortSignal(signal: AbortSignal): boolean {
  if (typeof Request === "undefined") {
    return true;
  }
  if (cachedNativeSignalCtor === undefined) {
    try {
      const probe = new Request("http://localhost");
      const ctor = probe.signal?.constructor;
      cachedNativeSignalCtor = typeof ctor === "function" ? (ctor as NativeAbortSignalCtor) : null;
    } catch {
      cachedNativeSignalCtor = null;
    }
  }
  return cachedNativeSignalCtor === null ? true : signal instanceof cachedNativeSignalCtor;
}

async function raceFetchWithAbort(promise: Promise<Response>, signal: AbortSignal): Promise<Response> {
  if (signal.aborted) {
    void promise.catch(() => undefined);
    throw signal.reason ?? new Error("The operation was aborted");
  }
  let onAbort: (() => void) | undefined;
  const abortPromise = new Promise<never>((_resolve, reject) => {
    onAbort = () => {
      reject(signal.reason ?? new Error("The operation was aborted"));
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([promise, abortPromise]);
  } finally {
    if (onAbort) {
      signal.removeEventListener("abort", onAbort);
    }
  }
}

async function extractForeignRequestBody(input: Request, method: string): Promise<BodyInit | undefined> {
  if (method === "GET" || method === "HEAD") {
    return undefined;
  }
  const rawBody: unknown = (input as { body?: unknown }).body;
  if (typeof rawBody === "string") {
    return rawBody;
  }
  if (rawBody instanceof ArrayBuffer || ArrayBuffer.isView(rawBody)) {
    return rawBody as BodyInit;
  }
  if (Object.prototype.toString.call(rawBody) === "[object ArrayBuffer]") {
    return new Uint8Array(rawBody as ArrayBuffer);
  }
  if (rawBody !== null && typeof input.arrayBuffer === "function") {
    const buffer = await input.arrayBuffer();
    if (buffer.byteLength === 0) {
      return undefined;
    }
    return buffer instanceof ArrayBuffer ? buffer : new Uint8Array(buffer);
  }
  return undefined;
}

async function normalizeForeignRequest(
  input: Request,
  method: string,
  requestInit: RequestInit,
): Promise<{ readonly target: string; readonly init: RequestInit }> {
  const normalizedInit: RequestInit = {
    ...requestInit,
    method: requestInit.method ?? input.method,
    headers: requestInit.headers !== undefined ? copyHeaders(requestInit.headers) : copyHeaders(input.headers),
  };
  if (normalizedInit.signal === undefined && "signal" in input && input.signal !== undefined && input.signal !== null) {
    normalizedInit.signal = input.signal;
  }
  if (normalizedInit.body === undefined) {
    const body = await extractForeignRequestBody(input, method);
    if (body !== undefined) {
      normalizedInit.body = body;
    }
  }
  return { target: input.url, init: normalizedInit };
}

async function invokeNativeFetch(
  fetchImpl: typeof globalThis.fetch,
  input: RequestInfo | URL,
  method: string,
  requestInit: RequestInit,
  omitInitWhenUnmodified: boolean,
): Promise<Response> {
  const initialSignal = requestInit.signal;
  if (
    initialSignal !== undefined &&
    initialSignal !== null &&
    !isNativeAbortSignal(initialSignal) &&
    initialSignal.aborted
  ) {
    throw initialSignal.reason ?? new Error("The operation was aborted");
  }

  let targetInput: RequestInfo | URL = input;
  let forwardedInit: RequestInit = requestInit;
  const isForeignRequest = isRequestLike(input) && !(typeof Request !== "undefined" && input instanceof Request);

  if (isForeignRequest) {
    const normalized = await normalizeForeignRequest(input, method, requestInit);
    targetInput = normalized.target;
    forwardedInit = normalized.init;
  } else if (isUrlLike(input) && !(typeof URL !== "undefined" && input instanceof URL)) {
    targetInput = input.href;
  }

  const activeSignal = forwardedInit.signal;
  if (activeSignal !== undefined && activeSignal !== null && !isNativeAbortSignal(activeSignal)) {
    if (activeSignal.aborted) {
      throw activeSignal.reason ?? new Error("The operation was aborted");
    }
    const { signal: _omitted, ...initWithoutSignal } = forwardedInit;
    return raceFetchWithAbort(fetchImpl(targetInput, initWithoutSignal), activeSignal);
  }

  return omitInitWhenUnmodified && !isForeignRequest ? fetchImpl(targetInput) : fetchImpl(targetInput, forwardedInit);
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

  if (fetchImpl !== globalThis.fetch) {
    return init === undefined && !injectedHeader ? fetchImpl(input) : fetchImpl(input, requestInit);
  }

  return invokeNativeFetch(fetchImpl, input, method, requestInit, init === undefined && !injectedHeader);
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
