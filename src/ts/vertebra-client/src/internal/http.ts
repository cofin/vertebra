import { abortReason, isRequestCompatibleSignal, raceWithAbort } from "./abort";

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function isSafeKey(key: string): boolean {
  return key !== "__proto__" && key !== "constructor" && key !== "prototype";
}

export function cancelUnusedBody(response: Response): void {
  if (response.body && !response.body.locked) {
    void response.body.cancel().catch(() => undefined);
  }
}

export function extractMediaType(contentType: string | null | undefined): string {
  if (typeof contentType !== "string" || contentType === "") {
    return "";
  }
  const semi = contentType.indexOf(";");
  return (semi === -1 ? contentType : contentType.slice(0, semi)).trim().toLowerCase();
}

export function hasEventStreamMediaType(contentType: string | null | undefined): boolean {
  return extractMediaType(contentType) === "text/event-stream";
}

export function hasHeaderCaseInsensitive(headers: Record<string, string> | undefined, lowerTarget: string): boolean {
  if (!headers) return false;
  for (const key in headers) {
    if (Object.hasOwn(headers, key) && key.toLowerCase() === lowerTarget) {
      return true;
    }
  }
  return false;
}

export function isHeadersInstance(value: unknown): value is Headers {
  return typeof Headers !== "undefined" && value instanceof Headers;
}

export function forEachHeader(
  source: HeadersInit | undefined | null,
  visit: (key: string, value: string) => void,
): void {
  if (source === undefined || source === null) return;
  if (isHeadersInstance(source)) {
    source.forEach((value, key) => {
      visit(key, value);
    });
    return;
  }
  if (Array.isArray(source)) {
    for (const entry of source) {
      if (Array.isArray(entry) && entry.length >= 2) {
        visit(String(entry[0]), String(entry[1]));
      }
    }
    return;
  }
  for (const key in source) {
    if (Object.hasOwn(source, key)) {
      const value = source[key];
      if (value !== undefined) visit(key, value);
    }
  }
}

export function setBearerHeader(
  headers: Headers | Record<string, string>,
  token: string,
  name = "authorization",
): void {
  const value = `Bearer ${token}`;
  if (isHeadersInstance(headers)) {
    headers.set(name, value);
  } else {
    headers[name] = value;
  }
}

export function stripSignal(init: RequestInit): RequestInit {
  if (!("signal" in init)) {
    return init;
  }
  const { signal: _omitted, ...rest } = init;
  return rest;
}

export async function raceFetchResponse(pending: Promise<Response>, signal: AbortSignal): Promise<Response> {
  let won = false;
  void pending.then(
    (response) => {
      if (!won && signal.aborted) {
        cancelUnusedBody(response);
      }
    },
    () => undefined,
  );
  const response = await raceWithAbort(pending, signal);
  won = true;
  return response;
}

export interface DispatchWithSignalOptions {
  readonly signal?: AbortSignal;
  readonly fetchImpl?: typeof fetch;
  readonly passForeignSignalToCustomFetch?: boolean;
}

export function prepareSignalInit(
  init: RequestInit,
  signal: AbortSignal | undefined,
  resolvedFetch: typeof fetch,
  passForeignSignalToCustomFetch?: boolean,
): { readonly init: RequestInit; readonly needsRace: boolean } {
  if (signal === undefined) {
    return { init: stripSignal(init), needsRace: false };
  }
  if (isRequestCompatibleSignal(signal)) {
    return { init: init.signal === signal ? init : { ...init, signal }, needsRace: false };
  }
  const stripped = stripSignal(init);
  if (passForeignSignalToCustomFetch && resolvedFetch !== globalThis.fetch) {
    return { init: { ...stripped, signal }, needsRace: true };
  }
  return { init: stripped, needsRace: true };
}

/** Dispatch a `fetch` call while isolating cross-realm `AbortSignal` instances. */
export function dispatchWithSignal(
  input: RequestInfo | URL,
  init: RequestInit,
  options: DispatchWithSignalOptions = {},
): Promise<Response> {
  const signal = options.signal ?? init.signal ?? undefined;
  if (signal?.aborted) {
    return Promise.reject(abortReason(signal));
  }
  const resolvedFetch = options.fetchImpl ?? globalThis.fetch;
  const prepared = prepareSignalInit(init, signal, resolvedFetch, options.passForeignSignalToCustomFetch);
  let pending: Promise<Response>;
  try {
    pending = resolvedFetch(input, prepared.init);
  } catch (err) {
    return Promise.reject(err);
  }
  return prepared.needsRace && signal !== undefined ? raceFetchResponse(pending, signal) : pending;
}
