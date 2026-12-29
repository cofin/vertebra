import { type CsrfFetchOptions, csrfFetch } from "../csrf";
import { assertNotAborted, isRequestCompatibleSignal, raceWithAbort } from "./abort";

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function cancelUnusedBody(response: Response): void {
  if (response.body && !response.body.locked) {
    void response.body.cancel().catch(() => undefined);
  }
}

export interface DispatchWithSignalOptions {
  readonly signal?: AbortSignal;
  readonly csrf?: CsrfFetchOptions | boolean;
  readonly fetchImpl?: typeof fetch;
  readonly passForeignSignalToCustomFetch?: boolean;
}

function stripSignal(init: RequestInit): RequestInit {
  if (!("signal" in init)) {
    return init;
  }
  const { signal: _omitted, ...rest } = init;
  return rest;
}

/** Dispatch a `fetch` (or optional `csrfFetch`) while isolating cross-realm `AbortSignal` instances. */
export async function dispatchWithSignal(
  input: RequestInfo | URL,
  init: RequestInit,
  options: DispatchWithSignalOptions = {},
): Promise<Response> {
  const signal = options.signal ?? init.signal ?? undefined;
  assertNotAborted(signal);
  const attachSignal = signal !== undefined && isRequestCompatibleSignal(signal);
  const baseInit: RequestInit = attachSignal ? { ...init, signal } : stripSignal(init);
  const csrf = options.csrf;
  const csrfEnabled = csrf !== undefined && csrf !== false;
  const csrfOpts = typeof csrf === "object" ? csrf : {};
  const fetchFn = options.fetchImpl ?? (csrfEnabled ? csrfOpts.fetch : undefined);
  const resolvedFetch = fetchFn ?? globalThis.fetch;
  const resolvedInit =
    !attachSignal &&
    signal !== undefined &&
    options.passForeignSignalToCustomFetch &&
    resolvedFetch !== globalThis.fetch
      ? { ...baseInit, signal }
      : baseInit;
  const pending = csrfEnabled
    ? csrfFetch(input, {
        ...csrfOpts,
        ...resolvedInit,
        ...(fetchFn !== undefined ? { fetch: fetchFn } : {}),
      })
    : resolvedFetch(input, resolvedInit);
  return !attachSignal && signal !== undefined ? raceWithAbort(pending, signal) : pending;
}
