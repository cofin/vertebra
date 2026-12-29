export interface NormalizeOriginOptions {
  readonly allowPath?: boolean;
  readonly allowWebSocket?: boolean;
  readonly allowCredentials?: boolean;
}

/** Whether `raw` is a path relative to the current origin: one leading `/`, not `//` or `/\`, ignoring tabs and newlines. */
export function isSingleSlashRelative(raw: string): boolean {
  const stripped = raw.replace(/[\t\r\n]/g, "");
  return stripped.startsWith("/") && !stripped.startsWith("//") && !stripped.startsWith("/\\");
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
  if ((parsed.protocol === "http:" || parsed.protocol === "https:") && parsed.host) {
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
