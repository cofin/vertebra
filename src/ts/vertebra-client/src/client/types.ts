export { computeBackoffDelay } from "./retry";

interface ClientConfig {
  /** Base URL of the Vertebra Python server. */
  baseURL: string;
  /** Custom headers to include in every request. */
  headers?: Record<string, string>;
  /** Request timeout in milliseconds. Default: 30000. */
  timeout?: number;
  /** Retry configuration for failed requests. */
  retry?: RetryConfig;
  /** WebSocket URL for HMR updates. */
  wsURL?: string;
  /** Read the current bearer token before each HTTP request. */
  getAccessToken?: () => string | null | Promise<string | null>;
  /** Refresh credentials after a 401. Return true when refresh succeeds. */
  onUnauthorized?: () => Promise<boolean>;
  /** Fetch credentials mode. Defaults to same-origin. */
  credentials?: RequestCredentials;
}

export type { ClientConfig };

export interface ClientCallOptions {
  headers?: Record<string, string>;
  timeout?: number;
  signal?: AbortSignal;
  /** Allow credential-refresh replay for this request. Defaults to safe HTTP methods. */
  retryUnauthorized?: boolean;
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
