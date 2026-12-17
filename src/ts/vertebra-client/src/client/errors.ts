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

/**
 * Factory to parse an error response and throw the appropriate ClientError.
 */
export async function throwParsedError(response: Response): Promise<never> {
  const status = response.status;
  let message = "An unexpected error occurred";
  let fieldErrors: Record<string, string[]> = {};

  try {
    const data: unknown = await response.json();
    if (data && typeof data === "object" && !Array.isArray(data)) {
      const record = data as Record<string, unknown>;
      const candidate = [record.detail, record.title, record.message, record.error].find(
        (value): value is string => typeof value === "string" && value.length > 0,
      );
      if (candidate !== undefined) {
        message = candidate;
      } else if (response.statusText) {
        message = response.statusText;
      }
      const rawFieldErrors = record.field_errors || record.errors;
      fieldErrors =
        rawFieldErrors !== null && typeof rawFieldErrors === "object" && !Array.isArray(rawFieldErrors)
          ? (rawFieldErrors as Record<string, string[]>)
          : {};
    } else if (response.statusText) {
      message = response.statusText;
    }
  } catch {
    // If not JSON, use the status text
    message = response.statusText || message;
  }

  if (status === 422) {
    throw new ValidationError(message, fieldErrors);
  }

  if (status >= 500) {
    throw new ServerError(message, status);
  }

  throw new ClientError(message, status);
}
