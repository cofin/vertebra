import type { ClientCallOptions } from "../client/types";

export function pickCallOptions(
  options?: ClientCallOptions,
  signalOverride?: AbortSignal,
): ClientCallOptions | undefined {
  const result: ClientCallOptions = {};
  if (signalOverride !== undefined) {
    result.signal = signalOverride;
  } else if (options?.signal !== undefined) {
    result.signal = options.signal;
  }
  if (options?.headers !== undefined) result.headers = options.headers;
  if (options?.timeout !== undefined) result.timeout = options.timeout;
  if (options?.retry !== undefined) result.retry = options.retry;
  if (options?.retryUnauthorized !== undefined) result.retryUnauthorized = options.retryUnauthorized;
  if (options?.requireBearer !== undefined) result.requireBearer = options.requireBearer;
  return Object.keys(result).length > 0 ? result : undefined;
}
