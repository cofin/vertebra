import { readSseEvents } from "../internal/sse_events";

export type JsonObject = Record<string, unknown>;

export function rpcObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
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
