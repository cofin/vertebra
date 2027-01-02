import { ARROW_FILE_MIME, ARROW_STREAM_MIME } from "../arrow";
import {
  cancelUnusedBody,
  extractMediaType,
  forEachHeader,
  hasHeaderCaseInsensitive,
  isPlainObject,
} from "../internal/http";

export interface ORDSLink {
  rel: string;
  href: string;
}

export interface ORDSCollectionResponse<T = Record<string, unknown>> {
  items: T[];
  hasMore: boolean;
  limit: number;
  offset: number;
  count: number;
  links: ORDSLink[];
}

export interface ORDSQueryOptions {
  q?: Record<string, unknown> | string;
  limit?: number;
  offset?: number;
  orderBy?: string;
  accept?: string;
  headers?: Record<string, string>;
  signal?: AbortSignal;
}

export interface ORDSRequestOptions {
  etag?: string;
  headers?: Record<string, string>;
  signal?: AbortSignal;
}

export interface ORDSClientOptions {
  baseUrl: string;
  headers?: Record<string, string>;
  getAuthHeaders?: () => Record<string, string> | Promise<Record<string, string>>;
  fetch?: typeof fetch;
}

export interface ORDSArrowResponse {
  buffer: ArrayBuffer;
  hasMore: boolean;
  limit: number;
  offset: number;
  count: number;
  headers: Record<string, string>;
}

export class ORDSError extends Error {
  readonly status: number;
  readonly method: string;
  readonly url: string;
  readonly payload: unknown;
  readonly headers: Record<string, string>;
  readonly errorCode?: string;

  constructor(options: {
    status: number;
    method: string;
    url: string;
    payload?: unknown;
    headers?: Record<string, string>;
    errorCode?: string;
    message?: string;
  }) {
    const code = options.errorCode ?? extractErrorCode(options.payload);
    const suffix = code ? ` (${code})` : "";
    super(options.message ?? `ORDS ${options.method.toUpperCase()} returned HTTP ${options.status}${suffix}`);
    this.name = "ORDSError";
    this.status = options.status;
    this.method = options.method.toUpperCase();
    this.url = options.url;
    this.payload = options.payload;
    this.headers = options.headers ?? {};
    if (code !== undefined) {
      this.errorCode = code;
    }
  }
}

export function encodeOrdsQbe(q: Record<string, unknown> | string): string {
  return typeof q === "string" ? q : JSON.stringify(q);
}

export class ORDSClient {
  private readonly baseUrl: string;
  private readonly defaultHeaders: Record<string, string>;
  private readonly getAuthHeaders?: () => Record<string, string> | Promise<Record<string, string>>;
  private readonly fetchImpl: typeof fetch;

  constructor(options: ORDSClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.defaultHeaders = { ...(options.headers ?? {}) };
    this.getAuthHeaders = options.getAuthHeaders;
    this.fetchImpl = options.fetch ?? ((input, init) => globalThis.fetch(input, init));
  }

  async list<T = Record<string, unknown>>(
    collectionPath: string,
    options?: ORDSQueryOptions,
  ): Promise<ORDSCollectionResponse<T>> {
    const url = this.buildCollectionUrl(collectionPath, options);
    const explicit = options?.accept !== undefined ? { Accept: options.accept } : undefined;
    const headers = await this.buildHeaders({ Accept: "application/json" }, options?.headers, explicit);
    const response = await this.send("GET", url, headers, undefined, options?.signal);
    const parsed = await parseJsonResponse(response, "GET", url);
    if (!isPlainObject(parsed) || !Array.isArray(parsed.items)) {
      throw new ORDSError({
        status: response.status,
        method: "GET",
        url,
        payload: parsed,
        headers: collectHeaders(response.headers),
        message: "Invalid ORDS collection response envelope",
      });
    }
    const items = parsed.items as T[];
    const links: ORDSLink[] = Array.isArray(parsed.links)
      ? parsed.links
          .filter(
            (entry): entry is Record<string, unknown> =>
              isPlainObject(entry) && typeof entry.rel === "string" && typeof entry.href === "string",
          )
          .map((entry) => ({ rel: entry.rel as string, href: entry.href as string }))
      : [];
    return {
      items,
      hasMore: Boolean(parsed.hasMore),
      limit: typeof parsed.limit === "number" ? parsed.limit : items.length,
      offset: typeof parsed.offset === "number" ? parsed.offset : 0,
      count: typeof parsed.count === "number" ? parsed.count : items.length,
      links,
    };
  }

  async listArrow(collectionPath: string, options?: ORDSQueryOptions): Promise<ORDSArrowResponse> {
    const url = this.buildCollectionUrl(collectionPath, options);
    const explicit = options?.accept !== undefined ? { Accept: options.accept } : undefined;
    const headers = await this.buildHeaders({}, options?.headers, explicit, { Accept: ARROW_STREAM_MIME });
    const response = await this.send("GET", url, headers, undefined, options?.signal);
    const respHeaders = collectHeaders(response.headers);
    const expectsArrow = options?.accept === undefined && !hasHeaderCaseInsensitive(options?.headers, "accept");
    if (expectsArrow) {
      const mediaType = extractMediaType(respHeaders["content-type"]);
      if (mediaType !== "" && mediaType !== ARROW_STREAM_MIME && mediaType !== ARROW_FILE_MIME) {
        cancelUnusedBody(response);
        throw new ORDSError({
          status: response.status,
          method: "GET",
          url,
          payload: respHeaders["content-type"],
          headers: respHeaders,
          message: `Unexpected Arrow IPC content-type: ${respHeaders["content-type"]}`,
        });
      }
    }
    const buffer = await response.arrayBuffer();
    return {
      buffer,
      hasMore: respHeaders["x-ords-has-more"] === "true",
      limit: parseHeaderInt(respHeaders["x-ords-limit"]),
      offset: parseHeaderInt(respHeaders["x-ords-offset"]),
      count: parseHeaderInt(respHeaders["x-ords-count"]),
      headers: respHeaders,
    };
  }

  async get<T = Record<string, unknown>>(
    collectionPath: string,
    id: string | number,
    options?: ORDSRequestOptions,
  ): Promise<T> {
    const url = this.buildItemUrl(collectionPath, id);
    const headers = await this.buildHeaders({ Accept: "application/json" }, options?.headers);
    const response = await this.send("GET", url, headers, undefined, options?.signal);
    return (await parseJsonResponse(response, "GET", url)) as T;
  }

  async create<T = Record<string, unknown>>(
    collectionPath: string,
    document: Record<string, unknown>,
    options?: ORDSRequestOptions,
  ): Promise<T> {
    const url = this.buildCollectionUrl(collectionPath);
    const headers = await this.buildHeaders(
      { "Content-Type": "application/json", Accept: "application/json" },
      options?.headers,
    );
    const response = await this.send("POST", url, headers, JSON.stringify(document), options?.signal);
    return (await parseJsonResponse(response, "POST", url)) as T;
  }

  async update<T = Record<string, unknown>>(
    collectionPath: string,
    id: string | number,
    document: Record<string, unknown>,
    options?: ORDSRequestOptions,
  ): Promise<T> {
    const url = this.buildItemUrl(collectionPath, id);
    const explicit =
      options?.etag !== undefined ? { "If-Match": validateEtag(options.etag, "ORDS update") } : undefined;
    const headers = await this.buildHeaders(
      { "Content-Type": "application/json", Accept: "application/json" },
      options?.headers,
      explicit,
    );
    const response = await this.send("PUT", url, headers, JSON.stringify(document), options?.signal);
    return (await parseJsonResponse(response, "PUT", url)) as T;
  }

  async remove<T = Record<string, unknown>>(
    collectionPath: string,
    id: string | number,
    options?: ORDSRequestOptions,
  ): Promise<T | undefined> {
    const url = this.buildItemUrl(collectionPath, id);
    const explicit =
      options?.etag !== undefined ? { "If-Match": validateEtag(options.etag, "ORDS remove") } : undefined;
    const headers = await this.buildHeaders({ Accept: "application/json" }, options?.headers, explicit);
    const response = await this.send("DELETE", url, headers, undefined, options?.signal);
    if (response.status === 204) {
      return undefined;
    }
    const text = await response.text();
    if (!text.trim()) {
      return undefined;
    }
    return parseJsonText(text, response, "DELETE", url) as T;
  }

  private buildCollectionUrl(collectionPath: string, options?: ORDSQueryOptions): string {
    const trimmed = collectionPath.replace(/^\/+/, "").replace(/\/+$/, "");
    let url: string;
    if (trimmed) {
      const segments = trimmed.split("/");
      const encoded: string[] = [];
      for (const segment of segments) {
        if (!segment || segment === "." || segment === "..") {
          throw new Error(`Invalid ORDS collection path: ${collectionPath}`);
        }
        encoded.push(encodeURIComponent(segment));
      }
      url = `${this.baseUrl}/${encoded.join("/")}/`;
    } else {
      url = `${this.baseUrl}/`;
    }
    if (!options) {
      return url;
    }
    const params = new URLSearchParams();
    if (options.q !== undefined) {
      params.set("q", encodeOrdsQbe(options.q));
    }
    if (options.limit !== undefined) {
      params.set("limit", String(options.limit));
    }
    if (options.offset !== undefined) {
      params.set("offset", String(options.offset));
    }
    if (options.orderBy !== undefined) {
      params.set("orderBy", options.orderBy);
    }
    const qs = params.toString();
    if (qs) {
      url = `${url}?${qs}`;
    }
    return url;
  }

  private buildItemUrl(collectionPath: string, id: string | number): string {
    const rawId = String(id);
    if (!rawId || rawId === "." || rawId === "..") {
      throw new Error(`Invalid ORDS item identifier: ${rawId}`);
    }
    return `${this.buildCollectionUrl(collectionPath)}${encodeURIComponent(rawId)}`;
  }

  private async buildHeaders(
    methodDefaults: Record<string, string>,
    override?: Record<string, string>,
    explicitOverrides?: Record<string, string>,
    aboveDefaults?: Record<string, string>,
  ): Promise<Record<string, string>> {
    const authHeaders = this.getAuthHeaders ? await this.getAuthHeaders() : {};
    return mergeHeadersCaseInsensitive(
      methodDefaults,
      this.defaultHeaders,
      aboveDefaults,
      authHeaders,
      override,
      explicitOverrides,
    );
  }

  private async send(
    method: string,
    url: string,
    headers: Record<string, string>,
    body?: string,
    signal?: AbortSignal,
  ): Promise<Response> {
    const init: RequestInit = { method, headers };
    if (body !== undefined) {
      init.body = body;
    }
    if (signal !== undefined) {
      init.signal = signal;
    }
    const response = await this.fetchImpl(url, init);
    if (!response.ok) {
      const respHeaders = collectHeaders(response.headers);
      const payload = await parseErrorPayload(response);
      throw new ORDSError({
        status: response.status,
        method,
        url,
        payload,
        headers: respHeaders,
      });
    }
    return response;
  }
}

function mergeHeadersCaseInsensitive(...layers: Array<Record<string, string> | undefined>): Record<string, string> {
  const entries = new Map<string, [string, string]>();
  for (const layer of layers) {
    forEachHeader(layer, (key, value) => {
      entries.set(key.toLowerCase(), [key, value]);
    });
  }
  const result: Record<string, string> = {};
  for (const [key, value] of entries.values()) {
    result[key] = value;
  }
  return result;
}

function validateEtag(raw: string, contextLabel: string): string {
  const trimmed = raw.trim();
  if (!trimmed || trimmed === "*" || /[\r\n\0]/.test(raw)) {
    throw new Error(`${contextLabel} requires a non-blank, non-wildcard ETag`);
  }
  return trimmed;
}

function extractErrorCode(payload: unknown): string | undefined {
  if (!isPlainObject(payload)) {
    return undefined;
  }
  const code = payload.code ?? payload["o:errorCode"];
  return typeof code === "string" && code.trim() ? code.trim() : undefined;
}

function collectHeaders(headers: Headers): Record<string, string> {
  const result: Record<string, string> = {};
  headers.forEach((value, key) => {
    result[key.toLowerCase()] = value;
  });
  return result;
}

function parseHeaderInt(raw: string | undefined): number {
  if (!raw) return 0;
  const parsed = Number.parseInt(raw, 10);
  return Number.isNaN(parsed) ? 0 : parsed;
}

function parseJsonText(text: string, response: Response, method: string, url: string): unknown {
  try {
    return JSON.parse(text) as unknown;
  } catch {
    throw new ORDSError({
      status: response.status,
      method,
      url,
      payload: text,
      headers: collectHeaders(response.headers),
      message: `Invalid JSON response from ORDS ${method.toUpperCase()}`,
    });
  }
}

async function parseJsonResponse(response: Response, method: string, url: string): Promise<unknown> {
  const text = await response.text();
  if (!text.trim()) {
    return {};
  }
  return parseJsonText(text, response, method, url);
}

async function parseErrorPayload(response: Response): Promise<unknown> {
  const text = await response.text();
  if (!text) {
    return undefined;
  }
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return text;
  }
}
