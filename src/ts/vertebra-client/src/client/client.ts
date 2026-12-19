import { type CsrfFetchOptions, csrfFetch } from "../csrf";
import { abortableDelay, forwardAbort, raceWithAbort } from "../internal/abort";
import type { WebSocketClient } from "../websocket";
import { NetworkError, TimeoutError, throwParsedError } from "./errors";
import { computeBackoffDelay } from "./retry";
import type { ClientCallOptions, ClientConfig, RouteResponse } from "./types";

type OptionalConfig = Pick<ClientConfig, "getAccessToken" | "onUnauthorized" | "credentials" | "wsOptions" | "csrf">;
type ResolvedConfig = Required<Omit<ClientConfig, keyof OptionalConfig>> & OptionalConfig;

interface BasePreparedRequest {
  url: string;
  method: string;
  body: BodyInit | undefined;
  requireBearer: boolean;
  canReplayUnauthorized: boolean;
  credentials: RequestCredentials;
  redirect: RequestRedirect | undefined;
  maxAttempts: number;
  initialDelay: number;
  retryableStatuses: number[];
}

type PreparedRequest =
  | (BasePreparedRequest & { managedAuth: true; reqHeaders: Headers })
  | (BasePreparedRequest & { managedAuth: false; reqHeaders: Readonly<Record<string, string>> });

class HttpClient {
  private readonly config: ResolvedConfig;
  private readonly defaultHeaders: Readonly<Record<string, string>>;
  private readonly defaultHasAuth: boolean;
  private readonly isAbsoluteBase: boolean;
  private authGeneration = 0;
  private readonly authRefreshes = new Map<
    string | null,
    { generation: number; result: Promise<boolean>; finished: boolean }
  >();
  private ws: WebSocketClient | null = null;
  private wsPromise: Promise<WebSocketClient> | null = null;
  private wsEpoch = 0;
  private parsedBase: { origin: string; protocol: string; loopback: boolean; hasUserInfo: boolean } | null = null;

  constructor(config: ClientConfig) {
    const baseURL = config.baseURL.replace(/\/$/, "");
    const timeout = config.timeout ?? 30_000;
    if (!Number.isFinite(timeout) || timeout < 0) {
      throw new TypeError("Request timeout must be a finite non-negative number");
    }
    this.config = {
      baseURL,
      headers: config.headers || {},
      timeout,
      wsURL: config.wsURL || deriveWsUrl(baseURL),
      wsOptions: config.wsOptions,
      getAccessToken: config.getAccessToken,
      onUnauthorized: config.onUnauthorized,
      credentials: config.credentials,
      allowInsecureLoopback: config.allowInsecureLoopback ?? false,
      csrf: config.csrf,
      retry: {
        maxAttempts: config.retry?.maxAttempts ?? 3,
        initialDelay: config.retry?.initialDelay ?? 1000,
        retryableStatuses: config.retry?.retryableStatuses ?? [408, 429, 500, 502, 503, 504],
      },
    };
    if (config.headers) {
      validateHeaders(config.headers);
    }
    this.defaultHeaders = buildNormalizedHeaders(config.headers);
    this.defaultHasAuth = Object.hasOwn(this.defaultHeaders, "authorization");
    this.isAbsoluteBase = baseURL.startsWith("http://") || baseURL.startsWith("https://");
  }

  /** Return the configured API origin for transports sharing this client. */
  getOrigin(): string {
    return this.base().origin;
  }

  /**
   * Make a typed REST call.
   */
  async call<TInput = unknown, TOutput = unknown>(
    method: string,
    path: string,
    input?: TInput,
    options: ClientCallOptions = {},
  ): Promise<TOutput> {
    const response = await this.callWithResponse<TInput, TOutput>(method, path, input, options);
    return response.data;
  }

  /**
   * Make a typed REST call and return the full response.
   */
  async callWithResponse<TInput = unknown, TOutput = unknown>(
    method: string,
    path: string,
    input?: TInput,
    options: ClientCallOptions = {},
  ): Promise<RouteResponse<TOutput>> {
    const timeoutMs = options.timeout ?? this.config.timeout;
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw new TypeError("Request timeout must be a finite non-negative number");
    }
    const req = this.prepareRequest(method, path, input, options);
    let lastError: Error | undefined;
    let authRetried = false;

    for (let attempt = 0; attempt <= req.maxAttempts; attempt++) {
      options.signal?.throwIfAborted();
      const controller = new AbortController();
      const timeoutId = timeoutMs > 0 ? setTimeout(() => controller.abort(), timeoutMs) : undefined;
      const detach = options.signal && forwardAbort(options.signal, controller);

      try {
        const attemptResult = await this.executeAttempt(req, controller.signal, authRetried);
        authRetried = attemptResult.authRetried;
        const { response } = attemptResult;

        if (!response.ok) {
          if (shouldRetryStatus(req, attempt, response.status)) {
            const delay = parseRetryDelay(response, req.initialDelay, attempt);
            void response.body?.cancel().catch(() => {
              // Body stream may already be locked or closed before retry.
            });
            await abortableDelay(delay, options.signal);
            continue;
          }
          await throwParsedError(response);
        }

        return await decodeRouteResponse<TOutput>(response);
      } catch (error: unknown) {
        lastError = mapAttemptError(error, controller.signal, options.signal);
        if (attempt < req.maxAttempts) {
          await abortableDelay(computeBackoffDelay(attempt, req.initialDelay), options.signal);
          continue;
        }
        throw lastError;
      } finally {
        if (timeoutId !== undefined) {
          clearTimeout(timeoutId);
        }
        detach?.();
      }
    }

    throw lastError ?? new NetworkError("Request failed after retries");
  }

  /**
   * Subscribe to a WebSocket channel. Returns an unsubscribe function.
   * Lazy-creates the WebSocket connection on first subscription.
   */
  subscribe<T>(channel: string, callback: (data: T) => void): () => void {
    if (this.ws) return this.ws.subscribe<T>(channel, (data) => callback(data));

    const epoch = this.wsEpoch;
    let cancelled = false;
    let unsubscribe: (() => void) | undefined;
    if (!this.wsPromise) {
      const pending = import("../websocket")
        .then(({ WebSocketClient }) => {
          if (this.wsEpoch !== epoch) {
            throw new Error("HttpClient closed");
          }
          const client = new WebSocketClient(this.config.wsURL, this.config.wsOptions);
          this.ws = client;
          return client;
        })
        .catch((error: unknown) => {
          if (this.wsPromise === pending) {
            this.wsPromise = null;
          }
          throw error;
        });
      this.wsPromise = pending;
    }
    void this.wsPromise.then(
      (ws) => {
        if (!cancelled && this.wsEpoch === epoch) {
          unsubscribe = ws.subscribe<T>(channel, (data) => callback(data));
        }
      },
      () => undefined,
    );
    return () => {
      if (cancelled) return;
      cancelled = true;
      unsubscribe?.();
      unsubscribe = undefined;
    };
  }

  /** Close the lazy WebSocket connection, cancel pending subscriptions, and reset auth refresh state. */
  close(): void {
    this.wsEpoch += 1;
    this.wsPromise = null;
    const ws = this.ws;
    this.ws = null;
    ws?.close();
    this.authGeneration += 1;
    this.authRefreshes.clear();
  }

  /** Parse the configured base URL on first use and reuse the result. */
  private base(): { origin: string; protocol: string; loopback: boolean; hasUserInfo: boolean } {
    if (!this.parsedBase) {
      const url = new URL(this.config.baseURL, globalThis.location?.href);
      this.parsedBase = {
        origin: url.origin,
        protocol: url.protocol,
        loopback: ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname),
        hasUserInfo: Boolean(url.username || url.password),
      };
    }
    return this.parsedBase;
  }

  private verifyAuthTarget(url: string, bearerProtected: boolean, fullPath?: string): void {
    const base = this.base();
    const permitsHttp = !bearerProtected || (base.loopback && this.config.allowInsecureLoopback);
    const secure = base.protocol === "https:" || (base.protocol === "http:" && permitsHttp);
    if (!secure || base.hasUserInfo) {
      throw new TypeError("Managed credentials require the configured HTTPS origin or explicit HTTP loopback");
    }
    if (this.isAbsoluteBase && fullPath !== undefined && isSimpleOriginPath(fullPath)) {
      return;
    }
    const target = new URL(url, globalThis.location?.href);
    if (target.origin !== base.origin || target.username || target.password) {
      throw new TypeError("Managed credentials require the configured HTTPS origin or explicit HTTP loopback");
    }
  }

  /** Set or clear the managed bearer on the per-call headers and return them. */
  private async authHeaders(headers: Headers, signal: AbortSignal): Promise<Headers> {
    signal.throwIfAborted();
    const value = this.config.getAccessToken?.();
    const token = !value || typeof value === "string" ? value : await raceWithAbort(value, signal);
    signal.throwIfAborted();
    if (token) {
      headers.set("authorization", `Bearer ${token}`);
    } else {
      headers.delete("authorization");
    }
    return headers;
  }

  private refreshAuth(credential: string | null, generation: number): Promise<boolean> {
    const previous = this.authRefreshes.get(credential);
    if (previous && (!previous.finished || generation <= previous.generation)) {
      return previous.result;
    }
    const result = Promise.resolve()
      .then(() => this.config.onUnauthorized?.() ?? false)
      .finally(() => {
        this.authGeneration += 1;
        const current = this.authRefreshes.get(credential);
        if (current?.result === result) current.finished = true;
        for (const [key, refresh] of this.authRefreshes) {
          if (this.authRefreshes.size <= 8) break;
          if (refresh.finished) this.authRefreshes.delete(key);
        }
      });
    this.authRefreshes.set(credential, { generation: this.authGeneration, result, finished: false });
    return result;
  }

  private prepareRequest(method: string, path: string, input: unknown, options: ClientCallOptions): PreparedRequest {
    const { url, fullPath, bodyInput } = this.buildUrl(path, method, input);
    const hasExplicitAuth = this.defaultHasAuth || hasHeader(options.headers, "authorization");
    const managedAuth = !hasExplicitAuth && Boolean(this.config.getAccessToken || this.config.onUnauthorized);
    const bearerProtected = Boolean(this.config.getAccessToken) || hasExplicitAuth;
    if (options.requireBearer && (!this.config.getAccessToken || hasExplicitAuth)) {
      throw new TypeError("This request requires a managed bearer token");
    }
    const authRequired = managedAuth || bearerProtected;
    if (authRequired) {
      this.verifyAuthTarget(url, bearerProtected, fullPath);
    }
    if (options.headers) {
      validateHeaders(options.headers);
    }
    let mergedHeaders = options.headers
      ? mergeNormalizedHeaders(this.defaultHeaders, options.headers)
      : this.defaultHeaders;
    if (
      isFormDataBody(bodyInput) &&
      mergedHeaders["content-type"] === "application/json" &&
      !hasHeader(options.headers, "content-type")
    ) {
      const nextHeaders = { ...mergedHeaders };
      delete nextHeaders["content-type"];
      mergedHeaders = nextHeaders;
    }
    const base = this.buildBasePreparedRequest(
      url,
      method,
      bodyInput,
      mergedHeaders,
      options,
      bearerProtected,
      authRequired,
    );
    if (managedAuth) {
      return { ...base, managedAuth: true, reqHeaders: new Headers(mergedHeaders) };
    }
    return { ...base, managedAuth: false, reqHeaders: mergedHeaders };
  }

  private buildBasePreparedRequest(
    url: string,
    method: string,
    bodyInput: unknown,
    mergedHeaders: Readonly<Record<string, string>>,
    options: ClientCallOptions,
    bearerProtected: boolean,
    authRequired: boolean,
  ): BasePreparedRequest {
    const upperMethod = method.toUpperCase();
    const safeMethod = upperMethod === "GET" || upperMethod === "HEAD";
    const rawIdempotencyKey = mergedHeaders["idempotency-key"];
    const hasIdempotencyKey = typeof rawIdempotencyKey === "string" && rawIdempotencyKey.trim().length > 0;
    const defaultReplayable = safeMethod || hasIdempotencyKey;

    let body = serializeRequestBody(bodyInput);
    if (typeof ReadableStream !== "undefined" && body instanceof ReadableStream && body.locked) {
      throw new TypeError("Request body ReadableStream is locked");
    }

    const bodyReplayable = !isNonReplayableBody(body);
    const canRetry = bodyReplayable && (options.retry ?? defaultReplayable);
    const canReplayUnauthorized =
      bodyReplayable && (options.retry === false ? false : (options.retryUnauthorized ?? defaultReplayable));

    if (canRetry || canReplayUnauthorized) {
      body = snapshotReplayableBody(body);
    }

    const defaultCredentials: RequestCredentials = bearerProtected ? "omit" : "same-origin";

    return {
      url,
      method,
      body,
      requireBearer: Boolean(options.requireBearer),
      canReplayUnauthorized,
      credentials: options.requireBearer ? "omit" : (this.config.credentials ?? defaultCredentials),
      redirect: authRequired ? "manual" : undefined,
      maxAttempts: canRetry ? (this.config.retry.maxAttempts ?? 3) : 0,
      initialDelay: this.config.retry.initialDelay ?? 1000,
      retryableStatuses: this.config.retry.retryableStatuses ?? [408, 429, 500, 502, 503, 504],
    };
  }

  private async executeAttempt(
    req: PreparedRequest,
    signal: AbortSignal,
    authRetried: boolean,
  ): Promise<{ response: Response; authRetried: boolean }> {
    const csrfConfig = !req.requireBearer ? this.config.csrf : undefined;
    const csrfOptions: CsrfFetchOptions | null =
      csrfConfig === true ? {} : csrfConfig && typeof csrfConfig === "object" ? csrfConfig : null;

    const fetchAttempt = (headers: HeadersInit) => {
      if (csrfOptions !== null) {
        return fetchCsrfResponse(req.url, {
          ...csrfOptions,
          method: req.method,
          headers: new Headers(headers),
          body: req.body,
          signal,
          credentials: req.credentials,
          redirect: req.redirect,
        });
      }
      return fetchResponse(req.url, {
        method: req.method,
        headers,
        body: req.body,
        signal,
        credentials: req.credentials,
        redirect: req.redirect,
      });
    };
    if (req.managedAuth) {
      const headers = await this.authHeaders(req.reqHeaders, signal);
      if (req.requireBearer && !headers.has("authorization")) {
        throw new TypeError("This request requires a managed bearer token");
      }
      const generation = this.authGeneration;
      let response = await fetchAttempt(headers);
      if (response.status === 401 && this.config.onUnauthorized && req.canReplayUnauthorized && !authRetried) {
        authRetried = true;
        response = await this.replayUnauthorized(
          response,
          req.reqHeaders,
          headers.get("authorization"),
          generation,
          signal,
          fetchAttempt,
        );
      }
      return { response, authRetried };
    }
    const response = await fetchAttempt(req.reqHeaders);
    return { response, authRetried };
  }

  private async replayUnauthorized(
    response: Response,
    reqHeaders: Headers,
    previousAuthorization: string | null,
    generation: number,
    signal: AbortSignal,
    fetchAttempt: (headers: HeadersInit) => Promise<Response>,
  ): Promise<Response> {
    if (!(await raceWithAbort(this.refreshAuth(previousAuthorization, generation), signal))) {
      return response;
    }
    await this.authHeaders(reqHeaders, signal);
    if (this.config.getAccessToken && !reqHeaders.has("authorization")) {
      return response;
    }
    void response.body?.cancel().catch(() => {
      // Body stream may already be locked or closed before auth retry.
    });
    signal.throwIfAborted();
    return fetchAttempt(reqHeaders);
  }

  /**
   * Build a URL with interpolated path parameters and optional query string.
   */
  private buildUrl(
    path: string,
    method: string,
    input?: unknown,
  ): { url: string; fullPath: string; bodyInput?: unknown } {
    const upperMethod = method.toUpperCase();
    const isGetOrHead = upperMethod === "GET" || upperMethod === "HEAD";
    if (!input || typeof input !== "object" || Array.isArray(input) || isRawBodyInit(input)) {
      return { url: this.joinUrl(path), fullPath: path, bodyInput: isGetOrHead ? undefined : input };
    }

    const record = input as Record<string, unknown>;
    if (path.indexOf("{") === -1 && path.indexOf(":") === -1) {
      if (!isGetOrHead) {
        return { url: this.joinUrl(path), fullPath: path, bodyInput: hasOwnKeys(record) ? input : undefined };
      }
      const fullPath = appendQueryParams(path, record);
      return { url: this.joinUrl(fullPath), fullPath, bodyInput: undefined };
    }

    const { fullPath, consumedKeys } = interpolatePathAndQuery(path, record, isGetOrHead);
    const url = this.joinUrl(fullPath);
    if (isGetOrHead) {
      return { url, fullPath, bodyInput: undefined };
    }

    return {
      url,
      fullPath,
      bodyInput: extractRemainingBody(record, consumedKeys),
    };
  }

  private joinUrl(fullPath: string): string {
    return `${this.config.baseURL}${fullPath.startsWith("/") ? "" : "/"}${fullPath}`;
  }
}

function shouldRetryStatus(req: PreparedRequest, attempt: number, status: number): boolean {
  return attempt < req.maxAttempts && req.retryableStatuses.includes(status) && !(req.managedAuth && status === 401);
}

function isJsonMediaType(contentType: string | null): boolean {
  if (!contentType) {
    return false;
  }
  const mediaType = (contentType.split(";", 1)[0] ?? "").trim().toLowerCase();
  return mediaType === "application/json" || mediaType === "application/problem+json" || mediaType.endsWith("+json");
}

async function decodeResponseBody<TOutput>(response: Response): Promise<TOutput> {
  const contentLength = response.headers.get("content-length");
  const contentType = response.headers.get("content-type");

  if (response.status === 204 || contentLength === "0") {
    return undefined as TOutput;
  }
  if (isJsonMediaType(contentType)) {
    const text = await response.text();
    return (text.length > 0 ? JSON.parse(text) : undefined) as TOutput;
  }
  return (await response.text()) as TOutput;
}

async function decodeRouteResponse<TOutput>(response: Response): Promise<RouteResponse<TOutput>> {
  const data = await decodeResponseBody<TOutput>(response);
  const rawRequestId = response.headers.get("X-Request-ID");
  let requestId: string | number | null = null;
  if (rawRequestId !== null) {
    requestId = /^\d+$/.test(rawRequestId) ? Number(rawRequestId) : rawRequestId;
  }

  return {
    data,
    status: response.status,
    headers: response.headers,
    requestId,
  };
}

function mapAttemptError(error: unknown, controllerSignal: AbortSignal, callerSignal?: AbortSignal): Error {
  callerSignal?.throwIfAborted();
  if (
    controllerSignal.aborted ||
    ((error instanceof DOMException || error instanceof Error) && error.name === "AbortError")
  ) {
    return new TimeoutError();
  }
  if (error instanceof NetworkError) {
    return error;
  }
  throw error;
}

function validateHeaders(headers: Record<string, string>): void {
  void new Headers(headers);
}

function hasOwnKeys(record: Record<string, unknown>): boolean {
  for (const key in record) {
    if (Object.hasOwn(record, key)) {
      return true;
    }
  }
  return false;
}

function buildNormalizedHeaders(headers?: Record<string, string>): Readonly<Record<string, string>> {
  const normalized: Record<string, string> = {};
  if (headers) {
    for (const [key, value] of Object.entries(headers)) {
      normalized[key.toLowerCase()] = value;
    }
  }
  if (!Object.hasOwn(normalized, "content-type")) {
    normalized["content-type"] = "application/json";
  }
  if (!Object.hasOwn(normalized, "accept")) {
    normalized.accept = "application/json";
  }
  return normalized;
}

function mergeNormalizedHeaders(
  defaults: Readonly<Record<string, string>>,
  overrides: Record<string, string>,
): Record<string, string> {
  const merged: Record<string, string> = { ...defaults };
  for (const [key, value] of Object.entries(overrides)) {
    merged[key.toLowerCase()] = value;
  }
  if (!Object.hasOwn(merged, "content-type")) {
    merged["content-type"] = "application/json";
  }
  if (!Object.hasOwn(merged, "accept")) {
    merged.accept = "application/json";
  }
  return merged;
}

function hasHeader(headers: Record<string, string> | undefined, target: string): boolean {
  if (!headers) return false;
  for (const key in headers) {
    if (Object.hasOwn(headers, key) && key.toLowerCase() === target) {
      return true;
    }
  }
  return false;
}

function isFormDataBody(value: unknown): value is FormData {
  return typeof FormData !== "undefined" && value instanceof FormData;
}

function isRawBodyInit(value: unknown): value is BodyInit {
  if (typeof value === "string" || value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    return true;
  }
  if (isFormDataBody(value)) {
    return true;
  }
  if (typeof Blob !== "undefined" && value instanceof Blob) {
    return true;
  }
  if (typeof URLSearchParams !== "undefined" && value instanceof URLSearchParams) {
    return true;
  }
  if (typeof ReadableStream !== "undefined" && value instanceof ReadableStream) {
    return true;
  }
  return false;
}

function serializeRequestBody(bodyInput: unknown): BodyInit | undefined {
  if (bodyInput === undefined) {
    return undefined;
  }
  return isRawBodyInit(bodyInput) ? bodyInput : JSON.stringify(bodyInput);
}

function isNonReplayableBody(body: BodyInit | undefined): boolean {
  if (body === undefined) {
    return false;
  }
  if (isFormDataBody(body)) {
    return true;
  }
  if (typeof ReadableStream !== "undefined" && body instanceof ReadableStream) {
    return true;
  }
  return false;
}

function snapshotReplayableBody(body: BodyInit | undefined): BodyInit | undefined {
  if (body === undefined || typeof body === "string") {
    return body;
  }
  if (body instanceof ArrayBuffer) {
    return body.slice(0);
  }
  if (ArrayBuffer.isView(body)) {
    return new Uint8Array(body.buffer, body.byteOffset, body.byteLength).slice();
  }
  if (typeof URLSearchParams !== "undefined" && body instanceof URLSearchParams) {
    return new URLSearchParams(body);
  }
  return body;
}

function deriveWsUrl(baseURL: string): string {
  if (/^https?:\/\//i.test(baseURL)) {
    return `${baseURL.replace(/^http/i, "ws")}/__vertebra/ws`;
  }
  const resolved = new URL(baseURL || "/", globalThis.location?.href ?? "http://localhost");
  const protocol = resolved.protocol === "https:" ? "wss:" : resolved.protocol === "http:" ? "ws:" : resolved.protocol;
  const pathname = resolved.pathname.replace(/\/$/, "");
  return `${protocol}//${resolved.host}${pathname}/__vertebra/ws`;
}

function isSimpleOriginPath(path: string): boolean {
  if (!path.startsWith("/") || path.startsWith("//")) {
    return false;
  }
  let end = path.length;
  const queryIdx = path.indexOf("?");
  if (queryIdx !== -1 && queryIdx < end) end = queryIdx;
  const hashIdx = path.indexOf("#");
  if (hashIdx !== -1 && hashIdx < end) end = hashIdx;

  for (let i = 0; i < end; i++) {
    const code = path.charCodeAt(i);
    if (code < 0x21 || code > 0x7e || code === 0x5c || code === 0x40) {
      return false;
    }
    if (code === 0x3a && path.charCodeAt(i + 1) === 0x2f && path.charCodeAt(i + 2) === 0x2f) {
      return false;
    }
  }
  return true;
}

function appendQueryParams(path: string, input: Record<string, unknown>): string {
  let queryParams: URLSearchParams | null = null;
  for (const key in input) {
    if (!Object.hasOwn(input, key)) continue;
    const value = input[key];
    if (value !== undefined && value !== null) {
      queryParams ??= new URLSearchParams();
      queryParams.append(key, String(value));
    }
  }
  return queryParams ? `${path}?${queryParams.toString()}` : path;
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

function interpolatePathAndQuery(
  path: string,
  input: Record<string, unknown>,
  isGetOrHead: boolean,
): { fullPath: string; consumedKeys: Set<string> | null } {
  let queryParams: URLSearchParams | null = null;
  const consumedKeys = new Set<string>();

  const interpolatedPath = path.replace(
    PLACEHOLDER_PATTERN,
    (
      match: string,
      wildcardName: string | undefined,
      braceName: string | undefined,
      braceType: string | undefined,
      colonPrefix: string | undefined,
      colonName: string | undefined,
    ): string => {
      const name = wildcardName ?? braceName ?? colonName ?? "";
      if (!Object.hasOwn(input, name)) {
        return match;
      }
      const value = input[name];
      if (value === undefined || value === null) {
        return match;
      }
      const strVal = String(value);
      const isCatchAll = wildcardName !== undefined || braceType === "path";
      const encoded = isCatchAll ? encodeCatchAllPath(name, strVal) : encodeSingleSegment(name, strVal);
      consumedKeys.add(name);
      return colonName !== undefined ? `${colonPrefix ?? ""}${encoded}` : encoded;
    },
  );

  if (isGetOrHead) {
    for (const key in input) {
      if (!Object.hasOwn(input, key) || consumedKeys.has(key)) continue;
      const value = input[key];
      if (value !== undefined && value !== null) {
        queryParams ??= new URLSearchParams();
        queryParams.append(key, String(value));
      }
    }
  }

  const fullPath = queryParams ? `${interpolatedPath}?${queryParams.toString()}` : interpolatedPath;
  return { fullPath, consumedKeys: consumedKeys.size > 0 ? consumedKeys : null };
}

function extractRemainingBody(
  input: Record<string, unknown>,
  consumedKeys: Set<string> | null,
): Record<string, unknown> | undefined {
  if (consumedKeys === null) {
    return hasOwnKeys(input) ? input : undefined;
  }
  const remaining: Record<string, unknown> = {};
  let remainingCount = 0;
  for (const key in input) {
    if (Object.hasOwn(input, key) && !consumedKeys.has(key)) {
      remaining[key] = input[key];
      remainingCount++;
    }
  }
  return remainingCount > 0 ? remaining : undefined;
}

async function fetchResponse(url: string, init: RequestInit): Promise<Response> {
  try {
    return await fetch(url, init);
  } catch (error) {
    if (error instanceof TypeError && !init.signal?.aborted) {
      throw new NetworkError(error.message);
    }
    throw error;
  }
}

async function fetchCsrfResponse(url: string, init: RequestInit & CsrfFetchOptions): Promise<Response> {
  try {
    return await csrfFetch(url, init);
  } catch (error) {
    if (error instanceof TypeError && !init.signal?.aborted) {
      throw new NetworkError(error.message);
    }
    throw error;
  }
}

const MAX_RETRY_AFTER_MS = 30_000;

/** Parse retry delay from response headers or compute exponential backoff. */
function parseRetryDelay(
  response: Response,
  initialDelay: number,
  attempt: number,
  maxRetryAfterMs = MAX_RETRY_AFTER_MS,
): number {
  const retryAfter = response.headers.get("Retry-After");
  if (retryAfter) {
    const trimmed = retryAfter.trim();
    if (trimmed.length > 0) {
      const seconds = Number(trimmed);
      if (Number.isFinite(seconds)) {
        return Math.min(maxRetryAfterMs, Math.max(0, seconds * 1000));
      }
      // Try HTTP date format
      const date = Date.parse(trimmed);
      if (!Number.isNaN(date)) {
        return Math.min(maxRetryAfterMs, Math.max(0, date - Date.now()));
      }
    }
  }
  return computeBackoffDelay(attempt, initialDelay);
}

export { HttpClient };
