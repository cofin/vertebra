import { isPlainObject } from "../../internal/http";
import {
  A2UI_PROTOCOL_VERSION,
  type A2UIActionInput,
  type A2UIActionPayload,
  type A2UIPathBinding,
  ARRAY_INDEX_PATTERN,
  FORBIDDEN_PATH_KEYS,
} from "./types";

/** Return `true` when `value` is an A2UI v1.0 `{"@path": "..."}` dynamic data binding. */
export function isA2UIPathBinding(value: unknown): value is A2UIPathBinding {
  if (!isPlainObject(value)) {
    return false;
  }
  const keys = Object.keys(value);
  return keys.length === 1 && keys[0] === "@path" && typeof value["@path"] === "string";
}

export function decodePointerSegments(pointer: string): string[] | null {
  if (pointer === "" || pointer === "/") {
    return [];
  }
  if (!pointer.startsWith("/") || /~(?![01])/.test(pointer)) {
    return null;
  }
  const segments = pointer
    .slice(1)
    .split("/")
    .map((segment) => segment.replace(/~1/g, "/").replace(/~0/g, "~"));
  for (const segment of segments) {
    if (FORBIDDEN_PATH_KEYS.has(segment)) {
      return null;
    }
  }
  return segments;
}

/** Resolve an RFC 6901 JSON Pointer against `dataModel`, returning `undefined` on missing or invalid paths. */
export function resolveA2UIPointer(pointer: string, dataModel: unknown): unknown {
  const segments = decodePointerSegments(pointer);
  if (segments === null) {
    return undefined;
  }
  let current: unknown = dataModel;
  for (const segment of segments) {
    if (Array.isArray(current)) {
      if (!ARRAY_INDEX_PATTERN.test(segment)) {
        return undefined;
      }
      const index = Number(segment);
      if (index >= current.length) {
        return undefined;
      }
      current = current[index];
      continue;
    }
    if (!isPlainObject(current) || !Object.hasOwn(current, segment)) {
      return undefined;
    }
    current = current[segment];
  }
  return current;
}

/**
 * Evaluate an A2UI v1.0 value or `{"@path": "..."}` binding against `dataModel`.
 *
 * Literal strings and plain objects without an exclusive `"@path"` key are preserved as-is,
 * while nested `{"@path": ...}` bindings inside objects and arrays are resolved recursively.
 */
export function resolveA2UIBinding(value: unknown, dataModel: unknown, fallback?: unknown): unknown {
  if (isA2UIPathBinding(value)) {
    const resolved = resolveA2UIPointer(value["@path"], dataModel);
    return resolved === undefined ? fallback : resolved;
  }
  if (Array.isArray(value)) {
    return value.map((item) => resolveA2UIBinding(item, dataModel, fallback));
  }
  if (isPlainObject(value)) {
    const out: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(value)) {
      if (FORBIDDEN_PATH_KEYS.has(key)) {
        continue;
      }
      const resolved = resolveA2UIBinding(entry, dataModel, fallback);
      if (resolved !== undefined) {
        out[key] = resolved;
      }
    }
    return out;
  }
  return value;
}

/** Build an A2UI v1.0 `action` envelope with `{"@path": ...}` context bindings resolved against `dataModel`. */
export function createA2UIActionPayload(input: A2UIActionInput): A2UIActionPayload {
  const dataModel = input.dataModel ?? {};
  const resolvedContext: Record<string, unknown> = {};
  if (input.context) {
    for (const [key, rawValue] of Object.entries(input.context)) {
      if (FORBIDDEN_PATH_KEYS.has(key)) {
        continue;
      }
      const resolved = resolveA2UIBinding(rawValue, dataModel);
      if (resolved !== undefined) {
        resolvedContext[key] = resolved;
      }
    }
  }

  return {
    version: A2UI_PROTOCOL_VERSION,
    action: {
      name: input.name,
      surfaceId: input.surfaceId,
      sourceComponentId: input.sourceComponentId,
      timestamp: input.timestamp ?? new Date().toISOString(),
      context: resolvedContext,
      ...(input.userMessage !== undefined ? { userMessage: input.userMessage } : {}),
      ...(input.metadata !== undefined ? { metadata: cloneObjectSafe(input.metadata) } : {}),
    },
  };
}

export function cloneObjectSafe(obj: Readonly<Record<string, unknown>>): Record<string, unknown> {
  const cloned: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(obj)) {
    if (FORBIDDEN_PATH_KEYS.has(key)) {
      continue;
    }
    cloned[key] = deepCloneSafe(entry);
  }
  return cloned;
}

export function deepCloneSafe(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => deepCloneSafe(item));
  }
  if (isPlainObject(value)) {
    return cloneObjectSafe(value);
  }
  return value;
}

export function deepMergeObjects(
  base: Readonly<Record<string, unknown>>,
  patch: Readonly<Record<string, unknown>>,
): Record<string, unknown> {
  const merged: Record<string, unknown> = { ...base };
  for (const [key, value] of Object.entries(patch)) {
    if (FORBIDDEN_PATH_KEYS.has(key)) {
      continue;
    }
    const existing = Object.hasOwn(base, key) ? base[key] : undefined;
    if (isPlainObject(existing) && isPlainObject(value)) {
      merged[key] = deepMergeObjects(existing, value);
    } else {
      merged[key] = deepCloneSafe(value);
    }
  }
  return merged;
}

function mergeOrCloneValue(existing: unknown, incoming: unknown, mode: "replace" | "merge"): unknown {
  if (mode === "merge" && isPlainObject(existing) && isPlainObject(incoming)) {
    return deepMergeObjects(existing, incoming);
  }
  return deepCloneSafe(incoming);
}

type Model = Readonly<Record<string, unknown>>;
type Update = "replace" | "merge" | "delete";
type Step = { object: Model; key: string } | { array: readonly unknown[]; index: number };

function arrayIndex(segment: string, length: number, append: boolean): number | undefined {
  if (append && segment === "-") return length;
  if (!ARRAY_INDEX_PATTERN.test(segment)) return undefined;
  const index = Number(segment);
  const max = append ? length : length - 1;
  return index <= max ? index : undefined;
}

export type PointerUpdateOutcome =
  | { readonly ok: true; readonly dataModel: Record<string, unknown>; readonly changed: boolean }
  | { readonly ok: false };

type StepOutcome =
  | { readonly kind: "step"; readonly step: Step; readonly next: unknown }
  | { readonly kind: "noop" }
  | { readonly kind: "invalid" };

function resolvePointerStep(current: unknown, key: string, mode: Update, isLast: boolean): StepOutcome {
  if (FORBIDDEN_PATH_KEYS.has(key)) return { kind: "invalid" };
  if (Array.isArray(current)) {
    const index = arrayIndex(key, current.length, mode !== "delete" && isLast);
    if (index === undefined) return { kind: "invalid" };
    return { kind: "step", step: { array: current, index }, next: current[index] };
  }
  if (isPlainObject(current)) {
    const present = Object.hasOwn(current, key);
    if (!present && mode === "delete") return { kind: "noop" };
    return { kind: "step", step: { object: current, key }, next: present ? current[key] : undefined };
  }
  if (current === undefined) {
    return mode === "delete" ? { kind: "noop" } : { kind: "step", step: { object: {}, key }, next: undefined };
  }
  return { kind: "invalid" };
}

/** Validate the entire pointer before copying the path from the leaf up. */
export function applyPointerUpdate(
  root: Model,
  segments: readonly string[],
  value: unknown,
  mode: Update,
): PointerUpdateOutcome {
  const path: Step[] = [];
  let current: unknown = root;
  for (let i = 0; i < segments.length; i += 1) {
    const key = segments[i];
    if (key === undefined) return { ok: false };
    const outcome = resolvePointerStep(current, key, mode, i === segments.length - 1);
    if (outcome.kind === "invalid") return { ok: false };
    if (outcome.kind === "noop") return { ok: true, dataModel: root, changed: false };
    path.push(outcome.step);
    current = outcome.next;
  }

  const child = mode === "delete" ? undefined : mergeOrCloneValue(current, value, mode);
  return { ok: true, dataModel: copyPath(root, path, child, mode === "delete"), changed: true };
}

function copyPath(root: Model, path: Step[], child: unknown, remove: boolean): Record<string, unknown> {
  for (let step = path.pop(); step; step = path.pop()) {
    if ("array" in step) {
      const copy = step.array.slice();
      if (remove) copy.splice(step.index, 1);
      else copy[step.index] = child;
      child = copy;
    } else {
      const copy = { ...step.object };
      if (remove) delete copy[step.key];
      else copy[step.key] = child;
      if (path.length === 0) return copy;
      child = copy;
    }
    remove = false;
  }
  return root;
}

/** Remove a member, preserving every unaffected branch and the original root on a miss. */
export function deleteAtPointer(root: Model, segments: readonly string[]): Record<string, unknown> {
  const outcome = applyPointerUpdate(root, segments, undefined, "delete");
  return outcome.ok ? outcome.dataModel : root;
}

/** Copy a valid path, preserving the original root when a segment cannot be written. */
export function upsertAtPointer(
  root: Model,
  segments: readonly string[],
  value: unknown,
  mode: "replace" | "merge",
): Record<string, unknown> {
  const outcome = applyPointerUpdate(root, segments, value, mode);
  return outcome.ok ? outcome.dataModel : root;
}
