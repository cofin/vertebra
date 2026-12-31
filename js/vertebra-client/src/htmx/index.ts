import { type CsrfFetchOptions, DEFAULT_CSRF_HEADER_NAME, getCsrfToken, isSafeMethod, isTrustedOrigin } from "../csrf";
import { normalizeOrigin } from "../internal/url";

/** Configuration options for {@link initHtmx}. */
export interface HtmxConfig {
  /**
   * Optional API base URL whose exact HTTP(S) origin is permitted to receive configured headers.
   */
  readonly baseURL?: string;
  /**
   * Default headers injected on trusted HTMX requests without overriding explicit headers.
   */
  readonly headers?: Record<string, string>;
  /**
   * Automatic CSRF header injection on unsafe HTMX requests targeting trusted origins.
   * Enabled by default; pass `false` to opt out or a {@link CsrfFetchOptions} object to customize.
   */
  readonly csrf?: boolean | CsrfFetchOptions;
  /**
   * Additional exact HTTP(S) origins permitted to receive configured {@link HtmxConfig.headers}.
   */
  readonly trustedOrigins?: readonly string[];
  /**
   * Optional error hook invoked when an `htmx:responseError` event fires.
   */
  readonly onError?: (detail: Record<string, unknown>) => void;
}

const BODY_METHODS: ReadonlySet<string> = new Set(["POST", "PUT", "PATCH"]);
const FORM_ENCODINGS = ["multipart/form-data", "application/x-www-form-urlencoded"];

function isFormContentType(value: unknown): boolean {
  if (typeof value !== "string") {
    return false;
  }
  const lower = value.toLowerCase();
  return FORM_ENCODINGS.some((encoding) => lower.includes(encoding));
}

function elementHasFormAttributes(element: Element): boolean {
  return isFormContentType(element.getAttribute("hx-encoding")) || isFormContentType(element.getAttribute("enctype"));
}

function targetHasFormEncoding(elt: unknown): boolean {
  if (elt === null || typeof elt !== "object") {
    return false;
  }
  if ("getAttribute" in elt && typeof elt.getAttribute === "function") {
    if (elementHasFormAttributes(elt as Element)) {
      return true;
    }
  } else if ("enctype" in elt && isFormContentType((elt as { enctype?: unknown }).enctype)) {
    return true;
  }

  if ("closest" in elt && typeof elt.closest === "function") {
    const ancestor = (elt as Element).closest("[hx-encoding], form[enctype]");
    if (ancestor && elementHasFormAttributes(ancestor)) {
      return true;
    }
  }

  return false;
}

function isFormDataBody(detail: Record<string, unknown>): boolean {
  if (typeof FormData === "undefined") {
    return false;
  }
  return detail.parameters instanceof FormData || detail.formData instanceof FormData;
}

function hasFormEncoding(detail: Record<string, unknown>, target: EventTarget | null): boolean {
  return isFormDataBody(detail) || isFormContentType(detail.encoding) || targetHasFormEncoding(detail.elt ?? target);
}

interface HeaderWriter {
  has(lowerName: string, rawName?: string): boolean;
  set(name: string, value: string, lowerName?: string): void;
}

function createHeaderWriter(rawHeaders: object): HeaderWriter | null {
  if (Array.isArray(rawHeaders)) {
    return null;
  }
  if (typeof Headers !== "undefined" && rawHeaders instanceof Headers) {
    return {
      has: (lowerName, rawName) => rawHeaders.has(rawName ?? lowerName),
      set: (name, value) => rawHeaders.set(name, value),
    };
  }
  const record = rawHeaders as Record<string, string>;
  let present: Set<string> | null = null;
  for (const key in record) {
    if (Object.hasOwn(record, key)) {
      present ??= new Set<string>();
      present.add(key.toLowerCase());
    }
  }
  return {
    has: (lowerName) => Boolean(present?.has(lowerName)),
    set: (name, value, lowerName) => {
      record[name] = value;
      present ??= new Set<string>();
      present.add(lowerName ?? name.toLowerCase());
    },
  };
}

function resolveBaseUrlOrigin(baseURL: string | undefined): string | null {
  return typeof baseURL === "string" ? normalizeOrigin(baseURL, { allowPath: true }) : null;
}

function resolveDocumentBase(doc: Document): { readonly href: string; readonly origin: string } | null {
  const candidates = [
    typeof doc.URL === "string" ? doc.URL : "",
    typeof globalThis.location?.href === "string" ? globalThis.location.href : "",
  ];
  for (const candidate of candidates) {
    if (!candidate) continue;
    try {
      const parsed = new URL(candidate);
      if ((parsed.protocol === "http:" || parsed.protocol === "https:") && parsed.origin !== "null") {
        return { href: parsed.href, origin: parsed.origin };
      }
    } catch {
      // Try next candidate.
    }
  }
  return null;
}

function resolveRequestTarget(
  rawPath: unknown,
  docBase: { readonly href: string; readonly origin: string } | null,
): string | null {
  if (typeof rawPath !== "string" || rawPath.trim() === "") {
    return null;
  }
  if (docBase !== null) {
    try {
      return new URL(rawPath, docBase.href).href;
    } catch {
      return null;
    }
  }
  return rawPath;
}

function resolveHeaderTrustedOrigins(config: HtmxConfig): readonly string[] | undefined {
  const csrfOptions = typeof config.csrf === "object" && config.csrf !== null ? config.csrf : undefined;
  const origins: string[] = [];
  const baseOrigin = resolveBaseUrlOrigin(config.baseURL);
  if (baseOrigin !== null) {
    origins.push(baseOrigin);
  }
  if (config.trustedOrigins) {
    origins.push(...config.trustedOrigins);
  }
  if (csrfOptions?.trustedOrigins) {
    origins.push(...csrfOptions.trustedOrigins);
  }
  return origins.length > 0 ? origins : undefined;
}

function applyHtmxCsrfHeader(
  csrfOptions: CsrfFetchOptions,
  csrfTrustedOrigins: readonly string[] | undefined,
  headerName: string,
  lowerHeaderName: string,
  target: string | null,
  currentOrigin: string | undefined,
  headers: HeaderWriter,
  verb: string,
): void {
  if (verb === "" || target === null) {
    return;
  }
  if (isSafeMethod(verb, csrfOptions.safeMethods)) {
    return;
  }
  if (!isTrustedOrigin(target, csrfTrustedOrigins, csrfOptions.currentOrigin ?? currentOrigin)) {
    return;
  }
  if (headers.has(lowerHeaderName, headerName)) {
    return;
  }
  const resolvedToken = csrfOptions.token !== undefined ? csrfOptions.token : getCsrfToken(csrfOptions);
  if (resolvedToken !== null && resolvedToken !== "") {
    headers.set(headerName, resolvedToken, lowerHeaderName);
  }
}

/**
 * Initialize HTMX 2 integration for Vertebra.
 *
 * Auto-intercepts HTMX requests to inject Vertebra headers on trusted origins,
 * auto-attach CSRF headers on trusted unsafe mutations, and
 * handle JSON bodies for body-bearing mutations.
 *
 * Returns a `dispose` callback that detaches both document event listeners.
 */
export function initHtmx(config: HtmxConfig): () => void {
  if (typeof document === "undefined") {
    return () => undefined;
  }

  const doc = document;
  const headerTrustedOrigins = resolveHeaderTrustedOrigins(config);
  const csrfEnabled = config.csrf !== false;
  const csrfOptions: CsrfFetchOptions = typeof config.csrf === "object" && config.csrf !== null ? config.csrf : {};
  const baseOrigin = resolveBaseUrlOrigin(config.baseURL);
  const csrfTrustedOrigins = csrfOptions.trustedOrigins ?? (baseOrigin !== null ? [baseOrigin] : undefined);
  const csrfHeaderName = csrfOptions.headerName ?? DEFAULT_CSRF_HEADER_NAME;
  const csrfLowerHeaderName = csrfHeaderName.toLowerCase();
  const configuredHeaders = config.headers
    ? Object.entries(config.headers).map(([key, value]) => [key, value, key.toLowerCase()] as const)
    : null;
  const needsTarget = (configuredHeaders !== null && configuredHeaders.length > 0) || csrfEnabled;
  let disposed = false;

  const applyConfiguredHeaders = (
    headers: HeaderWriter,
    target: string | null,
    docOrigin: string | undefined,
  ): void => {
    if (!configuredHeaders || configuredHeaders.length === 0 || target === null) {
      return;
    }
    if (!isTrustedOrigin(target, headerTrustedOrigins, docOrigin)) {
      return;
    }
    for (const [key, value, lower] of configuredHeaders) {
      if (!headers.has(lower, key)) {
        headers.set(key, value, lower);
      }
    }
  };

  const onConfigRequest = (event: Event): void => {
    if (!("detail" in event) || typeof event.detail !== "object" || event.detail === null) {
      return;
    }
    const detail = event.detail as Record<string, unknown>;
    if (typeof detail.headers !== "object" || detail.headers === null) {
      return;
    }
    const headers = createHeaderWriter(detail.headers);
    if (headers === null) {
      return;
    }
    const docBase = needsTarget ? resolveDocumentBase(doc) : null;
    const target = needsTarget ? resolveRequestTarget(detail.path, docBase) : null;

    applyConfiguredHeaders(headers, target, docBase?.origin);

    const rawVerb =
      typeof detail.verb === "string" ? detail.verb : typeof detail.method === "string" ? detail.method : "";
    const verb = rawVerb.toUpperCase();
    if (
      BODY_METHODS.has(verb) &&
      !headers.has("content-type", "Content-Type") &&
      !hasFormEncoding(detail, event.target)
    ) {
      headers.set("Content-Type", "application/json", "content-type");
    }

    if (csrfEnabled) {
      applyHtmxCsrfHeader(
        csrfOptions,
        csrfTrustedOrigins,
        csrfHeaderName,
        csrfLowerHeaderName,
        target,
        docBase?.origin,
        headers,
        verb,
      );
    }
  };

  const onResponseError = (event: Event): void => {
    if (!("detail" in event) || typeof event.detail !== "object" || event.detail === null) {
      return;
    }
    const detail = event.detail as Record<string, unknown>;
    console.error("[vertebra:htmx] request failed:", detail);
    config.onError?.(detail);
  };

  doc.addEventListener("htmx:configRequest", onConfigRequest);
  doc.addEventListener("htmx:responseError", onResponseError);

  return () => {
    if (disposed) {
      return;
    }
    disposed = true;
    doc.removeEventListener("htmx:configRequest", onConfigRequest);
    doc.removeEventListener("htmx:responseError", onResponseError);
  };
}
