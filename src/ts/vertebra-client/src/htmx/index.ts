import type { ClientConfig } from "../client/types";
import {
  CSRF_SAFE_METHODS,
  type CsrfFetchOptions,
  DEFAULT_CSRF_HEADER_NAME,
  getCsrfToken,
  isTrustedOrigin,
} from "../csrf";

/** Configuration options for {@link initHtmx}. */
export interface HtmxConfig extends ClientConfig {
  /**
   * Automatic CSRF header injection on unsafe HTMX requests targeting trusted origins.
   * Enabled by default; pass `false` to opt out or a {@link CsrfFetchOptions} object to customize.
   */
  readonly csrf?: boolean | CsrfFetchOptions;
}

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

function hasFormHeader(headers: Record<string, string>): boolean {
  return Object.entries(headers).some(
    ([key, value]) => key.toLowerCase() === "content-type" && isFormContentType(value),
  );
}

function hasFormEncoding(
  detail: Record<string, unknown>,
  headers: Record<string, string>,
  target: EventTarget | null,
): boolean {
  return hasFormHeader(headers) || isFormContentType(detail.encoding) || targetHasFormEncoding(detail.elt ?? target);
}

function hasHeaderCaseInsensitive(headers: Record<string, string>, headerName: string): boolean {
  const lowerTarget = headerName.toLowerCase();
  return Object.keys(headers).some((key) => key.toLowerCase() === lowerTarget);
}

function isSafeVerb(verb: string, safeMethods?: ReadonlySet<string> | readonly string[]): boolean {
  if (safeMethods === undefined) {
    return CSRF_SAFE_METHODS.has(verb);
  }
  for (const allowed of safeMethods) {
    if (allowed.toUpperCase() === verb) {
      return true;
    }
  }
  return false;
}

function applyHtmxCsrfHeader(
  config: HtmxConfig,
  detail: Record<string, unknown>,
  headers: Record<string, string>,
  verb: string,
): void {
  if (config.csrf === false || verb === "") {
    return;
  }
  const csrfOptions: CsrfFetchOptions = typeof config.csrf === "object" && config.csrf !== null ? config.csrf : {};
  if (isSafeVerb(verb, csrfOptions.safeMethods)) {
    return;
  }
  if (typeof detail.path !== "string" || !isTrustedOrigin(detail.path, csrfOptions.trustedOrigins)) {
    return;
  }
  const headerName = csrfOptions.headerName ?? DEFAULT_CSRF_HEADER_NAME;
  if (hasHeaderCaseInsensitive(headers, headerName)) {
    return;
  }
  const resolvedToken = csrfOptions.token !== undefined ? csrfOptions.token : getCsrfToken(csrfOptions);
  if (resolvedToken !== null && resolvedToken !== "") {
    headers[headerName] = resolvedToken;
  }
}

/**
 * Initialize HTMX 2 integration for Vertebra.
 *
 * Auto-intercepts HTMX requests to inject Vertebra headers,
 * auto-attach CSRF headers on trusted unsafe mutations, and
 * handle JSON bodies for mutations.
 */
export function initHtmx(config: HtmxConfig): void {
  if (typeof document === "undefined") return;

  document.addEventListener("htmx:configRequest", (event: Event) => {
    if (!("detail" in event) || typeof event.detail !== "object" || event.detail === null) {
      return;
    }
    const detail = event.detail as Record<string, unknown>;
    if (typeof detail.headers !== "object" || detail.headers === null) {
      return;
    }
    const headers = detail.headers as Record<string, string>;

    if (config.headers) {
      Object.assign(headers, config.headers);
    }

    const rawVerb =
      typeof detail.verb === "string" ? detail.verb : typeof detail.method === "string" ? detail.method : "";
    const verb = rawVerb.toUpperCase();
    if (verb !== "" && verb !== "GET" && !hasFormEncoding(detail, headers, event.target)) {
      headers["Content-Type"] = "application/json";
    }

    applyHtmxCsrfHeader(config, detail, headers, verb);
  });

  document.addEventListener("htmx:responseError", (event: Event) => {
    if (!("detail" in event) || typeof event.detail !== "object" || event.detail === null) {
      return;
    }
    console.error("[vertebra:htmx] request failed:", event.detail);
  });
}
