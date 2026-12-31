import { type CsrfFetchOptions, csrfFetch } from "../csrf";
import { abortReason } from "./abort";
import { type DispatchWithSignalOptions, prepareSignalInit, raceFetchResponse } from "./http";

export interface DispatchCsrfWithSignalOptions extends DispatchWithSignalOptions {
  readonly csrf?: CsrfFetchOptions | boolean;
}

/** Dispatch a `fetch` or optional `csrfFetch` while isolating cross-realm `AbortSignal` instances. */
export function dispatchCsrfWithSignal(
  input: RequestInfo | URL,
  init: RequestInit,
  options: DispatchCsrfWithSignalOptions = {},
): Promise<Response> {
  const signal = options.signal ?? init.signal ?? undefined;
  if (signal?.aborted) {
    return Promise.reject(abortReason(signal));
  }
  const csrf = options.csrf;
  const csrfEnabled = csrf !== undefined && csrf !== false;
  const csrfOpts = typeof csrf === "object" ? csrf : {};
  const fetchFn = options.fetchImpl ?? (csrfEnabled ? csrfOpts.fetch : undefined);
  const resolvedFetch = fetchFn ?? globalThis.fetch;
  const prepared = prepareSignalInit(init, signal, resolvedFetch, options.passForeignSignalToCustomFetch);
  let pending: Promise<Response>;
  try {
    pending = csrfEnabled
      ? csrfFetch(input, {
          ...csrfOpts,
          ...prepared.init,
          ...(fetchFn !== undefined ? { fetch: fetchFn } : {}),
        })
      : resolvedFetch(input, prepared.init);
  } catch (err) {
    return Promise.reject(err);
  }
  return prepared.needsRace && signal !== undefined ? raceFetchResponse(pending, signal) : pending;
}
