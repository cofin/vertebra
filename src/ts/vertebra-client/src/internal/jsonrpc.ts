import { isPlainObject } from "./http";

export type JsonObject = Record<string, unknown>;

export interface JsonRpcErrorObject {
  readonly code: number;
  readonly message: string;
  readonly data?: unknown;
}

export type JsonRpcEnvelopeResult =
  | { readonly kind: "ok"; readonly id: unknown; readonly result: unknown }
  | { readonly kind: "error"; readonly id: unknown; readonly error: JsonRpcErrorObject }
  | { readonly kind: "invalid"; readonly reason: "envelope" | "id" | "error" | "result" };

export function extractJsonRpcErrorObject(rawError: unknown): JsonRpcErrorObject | null {
  if (!isPlainObject(rawError)) return null;
  const { code, message, data } = rawError;
  if (typeof code !== "number" || !Number.isInteger(code) || typeof message !== "string") return null;
  return data === undefined ? { code, message } : { code, message, data };
}

export function rpcIdentifier(): string {
  return globalThis.crypto?.randomUUID?.() ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;
}

export function unwrapJsonRpcEnvelope(
  frame: unknown,
  options: { readonly requireVersion2?: boolean; readonly expectedId?: string | number } = {},
): JsonRpcEnvelopeResult {
  const { requireVersion2 = true, expectedId } = options;
  if (!isPlainObject(frame) || (requireVersion2 && frame.jsonrpc !== "2.0")) {
    return { kind: "invalid", reason: "envelope" };
  }
  if ("error" in frame) {
    if (expectedId !== undefined && frame.id != null && frame.id !== expectedId) {
      return { kind: "invalid", reason: "id" };
    }
    const error = extractJsonRpcErrorObject(frame.error);
    if (!error || "result" in frame) {
      return { kind: "invalid", reason: "error" };
    }
    return { kind: "error", id: frame.id, error };
  }
  if (expectedId !== undefined && frame.id !== expectedId) {
    return { kind: "invalid", reason: "id" };
  }
  if (!("result" in frame)) {
    return { kind: "invalid", reason: "result" };
  }
  return { kind: "ok", id: frame.id, result: frame.result };
}
