export interface RouteDefinition {
  readonly method: string;
  readonly path: string;
}

export type RouteRegistry = Readonly<Record<string, RouteDefinition>>;

export type RouteParamValue = string | number | boolean;

export type RouteQueryValue = RouteParamValue | readonly (RouteParamValue | null | undefined)[] | null | undefined;

export interface RouteUrlOptions {
  baseUrl?: string;
  query?: Record<string, RouteQueryValue>;
}

type EmptyRouteRegistry = Readonly<Record<never, RouteDefinition>>;

type ParamTypeFromConverter<T extends string> = T extends "int" | "i64" | "u64" | "float" | "f64"
  ? number
  : T extends "bool"
    ? boolean
    : T extends "uuid" | "str" | "string" | "path"
      ? string
      : string | number;

type ParseBraceToken<Token extends string> = Token extends `*${infer Name}`
  ? Name extends ""
    ? Record<never, never>
    : { readonly [K in Name]: string }
  : Token extends `${infer Name}:${infer Type}`
    ? Name extends ""
      ? Record<never, never>
      : { readonly [K in Name]: ParamTypeFromConverter<Type> }
    : Token extends ""
      ? Record<never, never>
      : { readonly [K in Token]: string | number };

type ExtractSegmentParams<Segment extends string> = Segment extends `:${infer Name}`
  ? Name extends ""
    ? Record<never, never>
    : { readonly [K in Name]: string | number }
  : Segment extends `${string}{${infer Token}}${infer Rest}`
    ? ParseBraceToken<Token> & ExtractSegmentParams<Rest>
    : Record<never, never>;

type ExtractPathSegments<P extends string> = P extends `${infer Head}/${infer Tail}`
  ? ExtractSegmentParams<Head> & ExtractPathSegments<Tail>
  : ExtractSegmentParams<P>;

type Simplify<T> = { -readonly [K in keyof T]: T[K] };

/**
 * Extract typed path parameters from a route path template.
 */
export type ExtractRouteParams<P extends string> = [P] extends [never]
  ? Record<never, never>
  : string extends P
    ? Record<string, RouteParamValue>
    : Simplify<ExtractPathSegments<P>>;

/**
 * Parameter object accepted by route builders for path template `P`.
 */
export type RouteParamsInput<P extends string> = [P] extends [never]
  ? Record<never, never> | undefined
  : string extends P
    ? Record<string, RouteParamValue> | undefined
    : keyof ExtractRouteParams<P> extends never
      ? Record<never, never> | undefined
      : ExtractRouteParams<P>;

type RoutePathOf<R extends RouteRegistry, K extends keyof R & string> = [K] extends [never]
  ? never
  : NonNullable<R[K]> extends { readonly path: infer P extends string }
    ? P
    : never;

type RouteCallArgs<P extends string> =
  undefined extends RouteParamsInput<P>
    ? [params?: RouteParamsInput<P>, options?: RouteUrlOptions]
    : [params: RouteParamsInput<P>, options?: RouteUrlOptions];

export interface CreateRoutesOptions<W extends RouteRegistry = EmptyRouteRegistry> {
  baseUrl?: string;
  websocketRoutes?: W;
}

export interface RouteHelpers<R extends RouteRegistry, W extends RouteRegistry = EmptyRouteRegistry> {
  readonly routes: R;
  route<K extends keyof R & string>(name: K, ...args: RouteCallArgs<RoutePathOf<R, K>>): string;
  wsUrl<K extends keyof W & string>(name: K, ...args: RouteCallArgs<RoutePathOf<W, K>>): string;
}

const PLACEHOLDER_PATTERN =
  /\{\*([^{}:/\s]+)\}|\{([^{}:/\s]+)(?::([^{}\s]+))?\}|(^|\/):([A-Za-z_][A-Za-z0-9_]*)(?=\/|$)/g;

function decodeSegmentSafely(segment: string): string {
  let current = segment;
  for (let i = 0; i < 4; i++) {
    try {
      const next = decodeURIComponent(current);
      if (next === current) {
        return current;
      }
      current = next;
    } catch {
      return current;
    }
  }
  return current;
}

function hasForbiddenSegmentChars(value: string, decoded: string): boolean {
  return value.includes("\\") || value.includes("\0") || decoded.includes("\\") || decoded.includes("\0");
}

function encodeSingleSegment(name: string, rawValue: string): string {
  if (rawValue.length === 0) {
    throw new Error(`Invalid route parameter "${name}": value must not be empty`);
  }
  const decoded = decodeSegmentSafely(rawValue);
  if (
    rawValue === "." ||
    rawValue === ".." ||
    decoded === "." ||
    decoded === ".." ||
    hasForbiddenSegmentChars(rawValue, decoded)
  ) {
    throw new Error(`Invalid route parameter "${name}": path traversal segment "${rawValue}" is not allowed`);
  }
  return encodeURIComponent(rawValue);
}

function encodeCatchAllPath(name: string, rawValue: string): string {
  const segments = rawValue.split("/");
  const encoded: string[] = [];
  for (const segment of segments) {
    if (segment.length === 0) {
      throw new Error(`Invalid route parameter "${name}": catch-all path must not contain empty segments`);
    }
    const decoded = decodeSegmentSafely(segment);
    if (
      segment === "." ||
      segment === ".." ||
      decoded === "." ||
      decoded === ".." ||
      decoded.includes("/") ||
      hasForbiddenSegmentChars(segment, decoded)
    ) {
      throw new Error(`Invalid route parameter "${name}": path traversal segment "${segment}" is not allowed`);
    }
    encoded.push(encodeURIComponent(segment));
  }
  return encoded.join("/");
}

function appendQuery(path: string, query?: Record<string, RouteQueryValue>): string {
  if (!query) {
    return path;
  }
  const pairs: string[] = [];
  for (const [k, v] of Object.entries(query)) {
    if (v === undefined || v === null) continue;
    if (Array.isArray(v)) {
      for (const item of v) {
        if (item === undefined || item === null) continue;
        pairs.push(`${encodeURIComponent(k)}=${encodeURIComponent(String(item))}`);
      }
      continue;
    }
    pairs.push(`${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`);
  }
  return pairs.length > 0 ? `${path}?${pairs.join("&")}` : path;
}

function mergeRouteOptions(
  defaultBaseUrl: string | undefined,
  callOptions: RouteUrlOptions | undefined,
): RouteUrlOptions | undefined {
  const baseUrl = callOptions?.baseUrl ?? defaultBaseUrl;
  const query = callOptions?.query;
  if (baseUrl === undefined && query === undefined) {
    return undefined;
  }
  const merged: RouteUrlOptions = {};
  if (baseUrl !== undefined) {
    merged.baseUrl = baseUrl;
  }
  if (query !== undefined) {
    merged.query = query;
  }
  return merged;
}

/**
 * Substitute `{*param}`, `{param:type}`, `{param}`, or `:param` placeholders in `pathTemplate`
 * and append optional query parameters.
 */
export function interpolateRoutePath(
  pathTemplate: string,
  params?: Record<string, RouteParamValue>,
  query?: Record<string, RouteQueryValue>,
): string {
  let resolved = pathTemplate.replace(
    PLACEHOLDER_PATTERN,
    (
      _match: string,
      wildcardName: string | undefined,
      braceName: string | undefined,
      braceType: string | undefined,
      colonPrefix: string | undefined,
      colonName: string | undefined,
    ): string => {
      const name = wildcardName ?? braceName ?? colonName ?? "";
      if (!params || !Object.hasOwn(params, name)) {
        throw new Error(`Missing required route parameter: "${name}"`);
      }
      const value = params[name];
      if (value === undefined || value === null) {
        throw new Error(`Missing required route parameter: "${name}"`);
      }
      const strVal = String(value);
      const isCatchAll = wildcardName !== undefined || braceType === "path";
      const encoded = isCatchAll ? encodeCatchAllPath(name, strVal) : encodeSingleSegment(name, strVal);
      return colonName !== undefined ? `${colonPrefix ?? ""}${encoded}` : encoded;
    },
  );
  if (!resolved.startsWith("/")) {
    resolved = `/${resolved}`;
  }
  return appendQuery(resolved, query);
}

/**
 * Build an HTTP URL from a route registry map, route key, path parameters, and options.
 */
export function routeUrl<R extends RouteRegistry, K extends keyof R & string>(
  routes: R,
  name: K,
  params?: Record<string, RouteParamValue>,
  options?: RouteUrlOptions,
): string {
  const entry = Object.hasOwn(routes, name) ? routes[name] : undefined;
  if (!entry) {
    throw new Error(`Unknown route: ${name}`);
  }
  const path = interpolateRoutePath(entry.path, params, options?.query);
  if (!options?.baseUrl) {
    return path;
  }
  const cleanBase = options.baseUrl.replace(/\/+$/, "");
  return `${cleanBase}${path}`;
}

function normalizeWsBase(rawBase: string | undefined): string {
  if (rawBase === undefined || rawBase.trim() === "") {
    throw new TypeError("wsUrl requires an explicit baseUrl outside browser environments");
  }
  let parsed: URL;
  try {
    parsed = new URL(rawBase);
  } catch {
    throw new TypeError(`Invalid WebSocket baseUrl: "${rawBase}"`);
  }
  if (parsed.username !== "" || parsed.password !== "") {
    throw new TypeError("WebSocket baseUrl must not contain embedded credentials");
  }
  let wsProtocol: string;
  if (parsed.protocol === "http:") {
    wsProtocol = "ws:";
  } else if (parsed.protocol === "https:") {
    wsProtocol = "wss:";
  } else if (parsed.protocol === "ws:" || parsed.protocol === "wss:") {
    wsProtocol = parsed.protocol;
  } else {
    throw new TypeError(`Unsupported WebSocket baseUrl protocol: "${parsed.protocol}"`);
  }
  const basePath = parsed.pathname.replace(/\/+$/, "");
  return `${wsProtocol}//${parsed.host}${basePath}`;
}

/**
 * Build a WebSocket (`ws:` or `wss:`) URL from a WebSocket route registry map,
 * route key, path parameters, and options.
 */
export function wsUrl<R extends RouteRegistry, K extends keyof R & string>(
  wsRoutes: R,
  name: K,
  params?: Record<string, RouteParamValue>,
  options?: RouteUrlOptions,
): string {
  const entry = Object.hasOwn(wsRoutes, name) ? wsRoutes[name] : undefined;
  if (!entry) {
    throw new Error(`Unknown WebSocket route: ${name}`);
  }
  const path = interpolateRoutePath(entry.path, params, options?.query);
  const rawBase =
    options?.baseUrl ?? (typeof window !== "undefined" && window.location ? window.location.origin : undefined);
  const wsBase = normalizeWsBase(rawBase);
  return `${wsBase}${path}`;
}

/**
 * Create a bound, typed route helper pair (`route` and `wsUrl`) for a route registry
 * with an optional default `baseUrl` and WebSocket route registry.
 */
export function createRoutes<const R extends RouteRegistry, const W extends RouteRegistry = EmptyRouteRegistry>(
  routes: R,
  options?: CreateRoutesOptions<W>,
): RouteHelpers<R, W> {
  const defaultBaseUrl = options?.baseUrl;
  const wsRoutes = (options?.websocketRoutes ?? {}) as W;

  return {
    routes,
    route<K extends keyof R & string>(name: K, ...args: RouteCallArgs<RoutePathOf<R, K>>): string {
      const [params, callOptions] = args as [Record<string, RouteParamValue> | undefined, RouteUrlOptions | undefined];
      return routeUrl(routes, name, params, mergeRouteOptions(defaultBaseUrl, callOptions));
    },
    wsUrl<K extends keyof W & string>(name: K, ...args: RouteCallArgs<RoutePathOf<W, K>>): string {
      const [params, callOptions] = args as [Record<string, RouteParamValue> | undefined, RouteUrlOptions | undefined];
      return wsUrl(wsRoutes, name, params, mergeRouteOptions(defaultBaseUrl, callOptions));
    },
  };
}
