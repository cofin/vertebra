import { isPlainObject, isSafeKey } from "./http";
import { QueryCache } from "./query_cache";

const PUBLIC_PATH_RE = /^\/[A-Za-z0-9/_.-]*$/;

const HTML_SCRIPT_ESCAPE_RE = /[<>&\u2028\u2029]/g;
const HTML_SCRIPT_ESCAPES: Readonly<Record<string, string>> = {
  "<": "\\u003c",
  ">": "\\u003e",
  "&": "\\u0026",
  "\u2028": "\\u2028",
  "\u2029": "\\u2029",
};

const FORBIDDEN_CREDENTIAL_KEYS = new Set([
  "accesstoken",
  "refreshtoken",
  "idtoken",
  "csrftoken",
  "apikey",
  "xapikey",
  "password",
  "secret",
  "authorization",
  "cookie",
  "setcookie",
]);

interface TransferEntry {
  path: string;
  data: unknown;
}

interface TransferEnvelope {
  version: 1;
  entries: TransferEntry[];
}

function isValidPublicPath(path: string): boolean {
  if (!PUBLIC_PATH_RE.test(path)) return false;
  if (path.includes("//") || path.includes("..")) return false;
  const segments = path.split("/");
  for (const segment of segments) {
    if (segment === "." || segment === "..") return false;
  }
  return true;
}

function isForbiddenKey(key: string): boolean {
  if (!isSafeKey(key)) return true;
  const normalized = key.replace(/[^a-zA-Z0-9]/g, "").toLowerCase();
  return FORBIDDEN_CREDENTIAL_KEYS.has(normalized);
}

function isStrictPlainObject(value: unknown): value is Record<string, unknown> {
  if (!isPlainObject(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function isSafeArray(value: unknown[], seen: WeakSet<object>): boolean {
  if (Object.getPrototypeOf(value) !== Array.prototype) return false;
  if (Object.getOwnPropertySymbols(value).length > 0) return false;
  if (Object.getOwnPropertyNames(value).length !== value.length + 1) return false;
  for (let i = 0; i < value.length; i++) {
    const desc = Object.getOwnPropertyDescriptor(value, i);
    if (!desc || desc.get !== undefined || desc.set !== undefined) return false;
    if (!isSafeTransferValue(desc.value, seen)) return false;
  }
  return true;
}

function isSafePlainObject(value: Record<string, unknown>, seen: WeakSet<object>): boolean {
  if (Object.getOwnPropertySymbols(value).length > 0) return false;
  for (const key of Object.getOwnPropertyNames(value)) {
    if (isForbiddenKey(key)) return false;
    const desc = Object.getOwnPropertyDescriptor(value, key);
    if (!desc || desc.get !== undefined || desc.set !== undefined) return false;
    if (!isSafeTransferValue(desc.value, seen)) return false;
  }
  return true;
}

function isSafeTransferValue(value: unknown, seen = new WeakSet<object>()): boolean {
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return true;
  }
  if (typeof value === "number") {
    return Number.isFinite(value);
  }
  if (typeof value !== "object" || seen.has(value)) {
    return false;
  }
  seen.add(value);
  try {
    if (Array.isArray(value)) {
      return isSafeArray(value, seen);
    }
    return isStrictPlainObject(value) && isSafePlainObject(value, seen);
  } finally {
    seen.delete(value);
  }
}

function escapeForHtmlScript(json: string): string {
  return json.replace(HTML_SCRIPT_ESCAPE_RE, (ch) => HTML_SCRIPT_ESCAPES[ch] ?? ch);
}

function hasExactKeys(obj: Record<string, unknown>, expected: readonly string[]): boolean {
  const keys = Object.getOwnPropertyNames(obj);
  if (keys.length !== expected.length) return false;
  for (const key of expected) {
    if (!Object.hasOwn(obj, key)) return false;
  }
  return true;
}

/**
 * Serialize approved fulfilled public GET entries from `cache` into a script-safe JSON envelope.
 */
export function dehydrate(cache: QueryCache, publicPaths: readonly string[]): string {
  const entries: TransferEntry[] = [];
  const seenPaths = new Set<string>();

  for (const path of publicPaths) {
    if (typeof path !== "string" || seenPaths.has(path) || !isValidPublicPath(path)) {
      continue;
    }
    seenPaths.add(path);
    const data = cache.publicData(path);
    if (data === undefined) {
      continue;
    }
    if (!isSafeTransferValue(data)) {
      continue;
    }
    entries.push({ path, data });
  }

  const envelope: TransferEnvelope = { version: 1, entries };
  return escapeForHtmlScript(JSON.stringify(envelope));
}

/**
 * Validate and atomically hydrate approved public GET entries into `cache` without overwriting active work.
 */
export function hydrate(cache: QueryCache, payload: string, publicPaths: readonly string[]): void {
  if (typeof payload !== "string") {
    throw new TypeError("Query transfer payload must be a JSON string");
  }

  const allowedPaths = new Set<string>();
  for (const path of publicPaths) {
    if (typeof path === "string" && isValidPublicPath(path)) {
      allowedPaths.add(path);
    }
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(payload);
  } catch {
    throw new TypeError("Query transfer payload is not valid JSON");
  }

  if (!isStrictPlainObject(parsed) || !hasExactKeys(parsed, ["version", "entries"])) {
    throw new TypeError("Query transfer payload has invalid envelope shape");
  }

  if (parsed.version !== 1) {
    throw new TypeError(`Unsupported query transfer version: ${String(parsed.version)}`);
  }

  if (!Array.isArray(parsed.entries)) {
    throw new TypeError("Query transfer entries must be an array");
  }

  const seenPaths = new Set<string>();
  const validated: TransferEntry[] = [];

  for (const item of parsed.entries) {
    if (!isStrictPlainObject(item) || !hasExactKeys(item, ["path", "data"])) {
      throw new TypeError("Query transfer entry has invalid shape");
    }
    const { path, data } = item;
    if (typeof path !== "string" || !isValidPublicPath(path) || !allowedPaths.has(path)) {
      throw new TypeError(`Query transfer path is not allowed: ${String(path)}`);
    }
    if (seenPaths.has(path)) {
      throw new TypeError(`Duplicate query transfer path: ${path}`);
    }
    if (!isSafeTransferValue(data)) {
      throw new TypeError(`Unsafe query transfer value for path: ${path}`);
    }
    seenPaths.add(path);
    validated.push({ path, data });
  }

  for (const { path, data } of validated) {
    const key = QueryCache.stableKey("GET", path, undefined);
    if (!cache.has(key)) {
      cache.set(key, data);
    }
  }
}
