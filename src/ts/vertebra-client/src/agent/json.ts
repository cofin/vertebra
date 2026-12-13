import { readSseEvents } from "../internal/sse_events";

export type JsonObject = Record<string, unknown>;

export function rpcObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export interface JsonRpcErrorObject {
  readonly code: number;
  readonly message: string;
  readonly data?: unknown;
}

export function extractJsonRpcErrorObject(rawError: unknown): JsonRpcErrorObject | null {
  if (!rpcObject(rawError)) return null;
  const { code, message, data } = rawError;
  if (typeof code !== "number" || !Number.isInteger(code) || typeof message !== "string") return null;
  return data === undefined ? { code, message } : { code, message, data };
}

export function rpcIdentifier(): string {
  return globalThis.crypto?.randomUUID?.() ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;
}

export async function consumeRpcSse(
  response: Response,
  onFrame: (event: unknown, eventName: string) => boolean | Promise<boolean>,
  signal?: AbortSignal,
): Promise<void> {
  const dispatched = await readSseEvents(
    response,
    (data, eventName) => onFrame(JSON.parse(data) as unknown, eventName),
    { signal },
  );
  if (dispatched === 0) throw new Error("JSON-RPC stream contains no complete response events");
}
