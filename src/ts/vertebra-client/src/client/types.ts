import type { CsrfFetchOptions } from "../csrf";
import type { WebSocketClientOptions } from "../websocket";

interface ClientConfig {
  /** Base URL of the Vertebra Python server. */
  baseURL: string;
  /** Custom headers to include in every request. */
  headers?: Record<string, string>;
  /** Request timeout in milliseconds. Default: 30000. */
  timeout?: number;
  /** Retry configuration for failed requests. */
  retry?: RetryConfig;
  /** WebSocket URL for channel subscriptions. */
  wsURL?: string;
  /** Options forwarded to the lazy-created WebSocketClient. */
  wsOptions?: WebSocketClientOptions;
  /** Read the current bearer token before each HTTP request. */
  getAccessToken?: () => string | null | Promise<string | null>;
  /** Refresh credentials after a 401. Return true when refresh succeeds. */
  onUnauthorized?: () => Promise<boolean>;
  /** Fetch credentials mode. Defaults to omit with a bearer supplier and same-origin otherwise. */
  credentials?: RequestCredentials;
  /** Allow managed bearer requests to use HTTP on localhost or a loopback IP. */
  allowInsecureLoopback?: boolean;
  /** Enable automatic CSRF token injection via csrfFetch for non-bearer requests. Default: false. */
  csrf?: boolean | CsrfFetchOptions;
}

export type { ClientConfig };

export interface ClientCallOptions {
  headers?: Record<string, string>;
  timeout?: number;
  signal?: AbortSignal;
  /** Allow one credential-refresh replay. Defaults to GET, HEAD, or requests with a nonblank Idempotency-Key. */
  retryUnauthorized?: boolean;
  /** Override network and HTTP status retries. Defaults to GET, HEAD, or requests with a nonblank Idempotency-Key; false disables both retries and 401 refresh. */
  retry?: boolean;
  /** Require a managed bearer token and omit cookies for this call. */
  requireBearer?: boolean;
}

export interface RetryConfig {
  /** Maximum number of retry attempts. Default: 3. */
  maxAttempts?: number;
  /** Initial delay in milliseconds for exponential backoff. Default: 1000. */
  initialDelay?: number;
  /** HTTP status codes that trigger a retry. Default: [408, 429, 500, 502, 503, 504]. */
  retryableStatuses?: number[];
}

export interface RouteResponse<T = unknown> {
  /** Response data. */
  data: T;
  /** HTTP status code. */
  status: number;
  /** Response headers. */
  headers: Headers;
  /** Unique request correlation ID. */
  requestId: string | number | null;
}
