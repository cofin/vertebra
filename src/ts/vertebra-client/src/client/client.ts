import { WebSocketClient } from "../websocket";
import { NetworkError, TimeoutError, throwParsedError } from "./errors";
import { computeBackoffDelay } from "./retry";
import type { ClientCallOptions, ClientConfig, RouteResponse } from "./types";

type AuthOptions = Pick<ClientConfig, "getAccessToken" | "onUnauthorized">;
type ResolvedConfig = Required<Omit<ClientConfig, keyof AuthOptions | "credentials">> &
  AuthOptions &
  Pick<ClientConfig, "credentials">;

interface BasePreparedRequest {
  url: string;
  method: string;
  body: string | undefined;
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
  private parsedBase: { origin: string; protocol: string; loopback: boolean; hasUserInfo: boolean } | null = null;

  constructor(config: ClientConfig) {
    const baseURL = config.baseURL.replace(/\/$/, "");
    this.config = {
      baseURL,
      headers: config.headers || {},
      timeout: config.timeout || 30000,
      wsURL: config.wsURL || `${config.baseURL.replace(/^http/, "ws")}/__vertebra/ws`,
      getAccessToken: config.getAccessToken,
      onUnauthorized: config.onUnauthorized,
      credentials: config.credentials,
      allowInsecureLoopback: config.allowInsecureLoopback ?? false,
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
    const req = this.prepareRequest(method, path, input, options);
    let lastError: Error | undefined;
    let authRetried = false;

    for (let attempt = 0; attempt <= req.maxAttempts; attempt++) {
      options.signal?.throwIfAborted();
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), options.timeout || this.config.timeout);
      const abortFromCaller = () => controller.abort(options.signal?.reason);
      options.signal?.addEventListener("abort", abortFromCaller, { once: true });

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
            await sleep(delay, options.signal);
            continue;
          }
          await throwParsedError(response);
        }

        return await decodeRouteResponse<TOutput>(response);
      } catch (error: unknown) {
        lastError = mapAttemptError(error, controller.signal, options.signal);
        if (attempt < req.maxAttempts) {
          await sleep(computeBackoffDelay(attempt, req.initialDelay), options.signal);
          continue;
        }
        throw lastError;
      } finally {
        clearTimeout(timeoutId);
        options.signal?.removeEventListener("abort", abortFromCaller);
      }
    }

    throw lastError ?? new NetworkError("Request failed after retries");
  }

  /**
   * Subscribe to a WebSocket channel. Returns an unsubscribe function.
   * Lazy-creates the WebSocket connection on first subscription.
   */
  subscribe<T>(channel: string, callback: (data: T) => void): () => void {
    if (!this.ws) {
      this.ws = new WebSocketClient(this.config.wsURL);
    }
    return this.ws.subscribe<T>(channel, (data) => callback(data));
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
    const token = await waitForSignal(this.config.getAccessToken?.(), signal);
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
    const hasExplicitAuth = this.defaultHasAuth || hasAuthorizationHeader(options.headers);
    const managedAuth = !hasExplicitAuth && Boolean(this.config.getAccessToken || this.config.onUnauthorized);
    const bearerProtected = Boolean(this.config.getAccessToken) || hasExplicitAuth;
    if (options.requireBearer && (!this.config.getAccessToken || hasExplicitAuth)) {
      throw new TypeError("This request requires a managed bearer token");
    }
    const authRequired = managedAuth || bearerProtected;
    if (authRequired) {
      this.verifyAuthTarget(url, bearerProtected, fullPath);
    }
    const base = this.buildBasePreparedRequest(url, method, bodyInput, options, bearerProtected, authRequired);
    if (options.headers) {
      validateHeaders(options.headers);
    }
    const mergedHeaders = options.headers
      ? mergeNormalizedHeaders(this.defaultHeaders, options.headers)
      : this.defaultHeaders;
    if (managedAuth) {
      return { ...base, managedAuth: true, reqHeaders: new Headers(mergedHeaders) };
    }
    return { ...base, managedAuth: false, reqHeaders: mergedHeaders };
  }

  private buildBasePreparedRequest(
    url: string,
    method: string,
    bodyInput: unknown,
    options: ClientCallOptions,
    bearerProtected: boolean,
    authRequired: boolean,
  ): BasePreparedRequest {
    const upperMethod = method.toUpperCase();
    const safeMethod = upperMethod === "GET" || upperMethod === "HEAD";
    const canRetry = options.retry ?? (!bearerProtected || safeMethod);
    const defaultCredentials: RequestCredentials = bearerProtected ? "omit" : "same-origin";

    return {
      url,
      method,
      body: bodyInput !== undefined ? JSON.stringify(bodyInput) : undefined,
      requireBearer: Boolean(options.requireBearer),
      canReplayUnauthorized: options.retryUnauthorized ?? safeMethod,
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
    const fetchAttempt = (headers: HeadersInit) =>
      fetchResponse(req.url, {
        method: req.method,
        headers,
        body: req.body,
        signal,
        credentials: req.credentials,
        redirect: req.redirect,
      });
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
    if (!(await waitForSignal(this.refreshAuth(previousAuthorization, generation), signal))) {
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
    const isGetOrHead = method === "GET" || method === "HEAD";
    if (!input || typeof input !== "object" || Array.isArray(input)) {
      return { url: this.joinUrl(path), fullPath: path, bodyInput: isGetOrHead ? undefined : input };
    }

    const record = input as Record<string, unknown>;
    if (path.indexOf("{") === -1) {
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

async function decodeResponseBody<TOutput>(response: Response): Promise<TOutput> {
  const contentLength = response.headers.get("content-length");
  const contentType = response.headers.get("content-type");

  if (response.status === 204 || contentLength === "0") {
    return undefined as TOutput;
  }
  if (contentType?.includes("application/json")) {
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
  normalized["content-type"] = "application/json";
  normalized.accept = "application/json";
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
  merged["content-type"] = "application/json";
  merged.accept = "application/json";
  return merged;
}

function hasAuthorizationHeader(headers?: Record<string, string>): boolean {
  if (!headers) return false;
  for (const key in headers) {
    if (Object.hasOwn(headers, key) && key.toLowerCase() === "authorization") {
      return true;
    }
  }
  return false;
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

function interpolatePathAndQuery(
  path: string,
  input: Record<string, unknown>,
  isGetOrHead: boolean,
): { fullPath: string; consumedKeys: Set<string> | null } {
  let interpolatedPath = path;
  let queryParams: URLSearchParams | null = null;
  let consumedKeys: Set<string> | null = null;

  for (const key in input) {
    if (!Object.hasOwn(input, key)) continue;
    const value = input[key];
    const placeholder = `{${key}}`;
    if (interpolatedPath.includes(placeholder)) {
      interpolatedPath = interpolatedPath.replaceAll(placeholder, encodeURIComponent(String(value)));
      consumedKeys ??= new Set<string>();
      consumedKeys.add(key);
    } else if (isGetOrHead && value !== undefined && value !== null) {
      queryParams ??= new URLSearchParams();
      queryParams.append(key, String(value));
    }
  }

  const fullPath = queryParams ? `${interpolatedPath}?${queryParams.toString()}` : interpolatedPath;
  return { fullPath, consumedKeys };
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

async function waitForSignal<T>(value: T | PromiseLike<T>, signal: AbortSignal): Promise<T> {
  signal.throwIfAborted();
  if (typeof (value as PromiseLike<T> | null | undefined)?.then !== "function") {
    return value as T;
  }
  let abort: (() => void) | undefined;
  const canceled = new Promise<never>((_, reject) => {
    abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
  });
  try {
    return await Promise.race([value, canceled]);
  } finally {
    if (abort) {
      signal.removeEventListener("abort", abort);
    }
  }
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const canceled = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", canceled);
      resolve();
    }, ms);
    if (signal?.aborted) {
      canceled();
    } else {
      signal?.addEventListener("abort", canceled, { once: true });
    }
  });
}

/** Parse retry delay from response headers or compute exponential backoff. */
function parseRetryDelay(response: Response, initialDelay: number, attempt: number): number {
  const retryAfter = response.headers.get("Retry-After");
  if (retryAfter) {
    const seconds = Number(retryAfter);
    if (!Number.isNaN(seconds)) {
      return seconds * 1000;
    }
    // Try HTTP date format
    const date = Date.parse(retryAfter);
    if (!Number.isNaN(date)) {
      return Math.max(0, date - Date.now());
    }
  }
  return computeBackoffDelay(attempt, initialDelay);
}

export { HttpClient };
