import { isPlainObject, isSafeKey } from "../internal/http";

export class ClientError extends Error {
  constructor(
    message: string,
    public status?: number,
  ) {
    super(message);
    this.name = "ClientError";
  }
}

export class NetworkError extends ClientError {
  constructor(message = "Network request failed") {
    super(message);
    this.name = "NetworkError";
  }
}

export class TimeoutError extends ClientError {
  constructor(message = "Request timed out") {
    super(message, 408);
    this.name = "TimeoutError";
  }
}

export class ServerError extends ClientError {
  constructor(message: string, status: number) {
    super(message, status);
    this.name = "ServerError";
  }
}

export class ValidationError extends ClientError {
  constructor(
    message: string,
    public fieldErrors: Record<string, string[]> = {},
  ) {
    super(message, 422);
    this.name = "ValidationError";
  }
}

function extractErrorMessage(data: Record<string, unknown>, fallback: string): string {
  for (const field of ["detail", "title", "message", "error"] as const) {
    const value = data[field];
    if (typeof value === "string" && value.length > 0) {
      return value;
    }
  }
  return fallback;
}

function sanitizeFieldErrors(raw: unknown): Record<string, string[]> {
  if (!isPlainObject(raw)) {
    return {};
  }
  const sanitized: Record<string, string[]> = {};
  for (const key in raw) {
    if (!Object.hasOwn(raw, key) || !isSafeKey(key)) {
      continue;
    }
    const value = raw[key];
    if (Array.isArray(value) && value.every((item): item is string => typeof item === "string")) {
      sanitized[key] = value;
    }
  }
  return sanitized;
}

/**
 * Factory to parse an error response and throw the appropriate ClientError.
 */
export async function throwParsedError(response: Response): Promise<never> {
  const status = response.status;
  const fallback = response.statusText || "An unexpected error occurred";
  let message = fallback;
  let fieldErrors: Record<string, string[]> = {};

  try {
    const data: unknown = await response.json();
    if (isPlainObject(data)) {
      message = extractErrorMessage(data, fallback);
      fieldErrors = sanitizeFieldErrors(data.field_errors ?? data.errors);
    }
  } catch {
    message = fallback;
  }

  if (status === 422) {
    throw new ValidationError(message, fieldErrors);
  }

  if (status >= 500) {
    throw new ServerError(message, status);
  }

  throw new ClientError(message, status);
}
