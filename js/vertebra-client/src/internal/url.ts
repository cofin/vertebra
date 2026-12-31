export interface NormalizeOriginOptions {
  readonly allowPath?: boolean;
  readonly allowWebSocket?: boolean;
  readonly allowCredentials?: boolean;
}

export interface LocationOriginInfo {
  readonly origin: string;
  readonly href: string;
}

export const LOOPBACK_HOSTS: ReadonlySet<string> = new Set(["localhost", "127.0.0.1", "[::1]"]);

const PROTOCOL_REWRITES: Record<"http" | "ws", ReadonlyArray<readonly [string, string]>> = {
  http: [
    ["ws://", "http://"],
    ["wss://", "https://"],
  ],
  ws: [
    ["http://", "ws://"],
    ["https://", "wss://"],
  ],
};

/** Whether `raw` is a path relative to the current origin: one leading `/`, not `//` or `/\`, ignoring tabs and newlines. */
export function isSingleSlashRelative(raw: string): boolean {
  const stripped = raw.replace(/[\t\r\n]/g, "");
  return stripped.startsWith("/") && !stripped.startsWith("//") && !stripped.startsWith("/\\");
}

export function isHttpProtocol(protocol: string): boolean {
  return protocol === "http:" || protocol === "https:";
}

export function parseHttpUrl(value: string): URL | null {
  try {
    const parsed = new URL(value);
    return isHttpProtocol(parsed.protocol) ? parsed : null;
  } catch {
    return null;
  }
}

export function resolveHttpEndpoint(endpoint: string, locationInfo: { readonly href: string } | null): URL | null {
  const direct = parseHttpUrl(endpoint);
  if (direct !== null) {
    return direct;
  }
  if (locationInfo === null) {
    return null;
  }
  try {
    const resolved = new URL(endpoint, locationInfo.href);
    return isHttpProtocol(resolved.protocol) ? resolved : null;
  } catch {
    return null;
  }
}

export function toWebSocketProtocol(protocol: string): string {
  if (protocol === "http:") return "ws:";
  if (protocol === "https:") return "wss:";
  return protocol;
}

export function rewriteUrlProtocol(rawUrl: string, target: "http" | "ws", relativeSlashOnly = false): string {
  const trimmed = relativeSlashOnly ? rawUrl.trim() : rawUrl;
  const fallback = relativeSlashOnly ? rawUrl : trimmed;
  const lower = trimmed.toLowerCase();
  for (const [from, to] of PROTOCOL_REWRITES[target]) {
    if (lower.startsWith(from)) {
      return `${to}${trimmed.slice(from.length)}`;
    }
  }
  const base = globalThis.location?.href;
  if (!base || (relativeSlashOnly && !trimmed.startsWith("/"))) {
    return fallback;
  }
  try {
    const resolved = new URL(trimmed, base);
    if (target === "ws") {
      resolved.protocol = toWebSocketProtocol(resolved.protocol);
    }
    return resolved.toString();
  } catch {
    return fallback;
  }
}

/** Normalize an HTTP(S) (or optionally WS(S)) origin string, returning `null` when invalid. */
export function normalizeOrigin(value: string, options: NormalizeOriginOptions = {}): string | null {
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
  if (!options.allowCredentials && (parsed.username !== "" || parsed.password !== "")) {
    return null;
  }
  if (!options.allowPath && (parsed.pathname !== "/" || parsed.search !== "" || parsed.hash !== "")) {
    return null;
  }
  if (options.allowWebSocket && (parsed.protocol === "ws:" || parsed.protocol === "wss:")) {
    return parsed.host ? `${parsed.protocol === "wss:" ? "https:" : "http:"}//${parsed.host}` : null;
  }
  if (isHttpProtocol(parsed.protocol) && parsed.host) {
    return parsed.origin === "null" ? null : parsed.origin;
  }
  return null;
}

/** Normalize an HTTP(S) origin string, optionally allowing path/query/hash components (for `location.href`). */
export function normalizeHttpOrigin(value: string, allowPath = false): string | null {
  return normalizeOrigin(value, { allowPath });
}

/** Resolve the current `globalThis.location` origin as an HTTP(S) origin string, or `null` outside browsers. */
export function resolveCurrentLocationOrigin(options: NormalizeOriginOptions = {}): string | null {
  const loc = typeof globalThis.location === "object" ? globalThis.location : null;
  if (!loc) {
    return null;
  }
  if (typeof loc.origin === "string" && loc.origin !== "" && loc.origin !== "null") {
    return normalizeOrigin(loc.origin, options);
  }
  if (typeof loc.href === "string" && loc.href !== "") {
    return normalizeOrigin(loc.href, { ...options, allowPath: true });
  }
  return null;
}

/** Resolve the current `globalThis.location` origin and href, preferring `href`. */
export function resolveCurrentLocationInfo(): LocationOriginInfo | null {
  const loc = typeof globalThis.location === "object" ? globalThis.location : null;
  if (!loc) {
    return null;
  }
  if (typeof loc.href === "string" && loc.href !== "") {
    const parsedHref = parseHttpUrl(loc.href);
    if (parsedHref !== null && parsedHref.origin !== "null") {
      return { origin: parsedHref.origin, href: parsedHref.href };
    }
  }
  if (typeof loc.origin === "string" && loc.origin !== "" && loc.origin !== "null") {
    const parsedOrigin = parseHttpUrl(loc.origin);
    if (parsedOrigin !== null && parsedOrigin.origin !== "null") {
      return { origin: parsedOrigin.origin, href: parsedOrigin.href };
    }
  }
  return null;
}
