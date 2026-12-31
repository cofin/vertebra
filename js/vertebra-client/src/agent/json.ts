import { forEachHeader, setBearerHeader } from "../internal/http";
import { readSseEvents } from "../internal/sse_events";

export {
  extractJsonRpcErrorObject,
  type JsonObject,
  type JsonRpcEnvelopeResult,
  type JsonRpcErrorObject,
  rpcIdentifier,
  unwrapJsonRpcEnvelope,
} from "../internal/jsonrpc";

export interface AgentHeaderOptions {
  readonly baseHeaders?: HeadersInit;
  readonly extraHeaders?: HeadersInit;
  readonly tokenProvider?: () => string | null | undefined | Promise<string | null | undefined>;
  readonly traceparent?: string | null;
  readonly tracestate?: string | null;
  readonly accept?: string;
  readonly contentType?: string;
  readonly skipBaseAuthorization?: boolean;
}

export async function buildAgentHeaders(options: AgentHeaderOptions): Promise<Record<string, string>> {
  const headers: Record<string, string> = {};
  const setNormalized = (key: string, value: string): void => {
    headers[key.toLowerCase()] = value;
  };
  forEachHeader(options.baseHeaders, (key, value) => {
    const lower = key.toLowerCase();
    if (options.skipBaseAuthorization && lower === "authorization") return;
    headers[lower] = value;
  });
  forEachHeader(options.extraHeaders, setNormalized);
  if (options.contentType !== undefined && !Object.hasOwn(headers, "content-type")) {
    headers["content-type"] = options.contentType;
  }
  if (options.accept !== undefined && !Object.hasOwn(headers, "accept")) {
    headers.accept = options.accept;
  }
  if (options.traceparent) {
    headers.traceparent = options.traceparent;
  }
  if (options.tracestate) {
    headers.tracestate = options.tracestate;
  }
  if (options.tokenProvider) {
    const token = await options.tokenProvider();
    if (token) {
      setBearerHeader(headers, token);
    }
  }
  return headers;
}

export interface ConsumeRpcSseOptions {
  readonly signal?: AbortSignal;
  readonly allowEmpty?: boolean;
  readonly parseError?: (data: string, cause: unknown) => Error;
  readonly emptyError?: () => Error;
}

export async function consumeRpcSse(
  response: Response,
  onFrame: (event: unknown, eventName: string) => boolean | Promise<boolean>,
  signalOrOptions?: AbortSignal | ConsumeRpcSseOptions,
): Promise<void> {
  const opts: ConsumeRpcSseOptions =
    signalOrOptions !== undefined && "aborted" in signalOrOptions
      ? { signal: signalOrOptions }
      : (signalOrOptions ?? {});
  const dispatched = await readSseEvents(
    response,
    (data, eventName) => {
      let parsed: unknown;
      try {
        parsed = JSON.parse(data) as unknown;
      } catch (err) {
        if (opts.parseError) {
          throw opts.parseError(data, err);
        }
        throw err;
      }
      return onFrame(parsed, eventName);
    },
    { signal: opts.signal },
  );
  if (dispatched === 0 && !opts.allowEmpty) {
    throw opts.emptyError ? opts.emptyError() : new Error("JSON-RPC stream contains no complete response events");
  }
}
