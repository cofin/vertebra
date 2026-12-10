import { rpcObject } from "./json";

export const A2UI_PROTOCOL_VERSION = "1.0" as const;
export const A2UI_MIME_TYPE = "application/a2ui+json" as const;
export const A2UI_MCP_EXTENSION = "org.a2ui/ui" as const;
export const A2UI_A2A_EXTENSION = "https://a2ui.org/a2a-extension/a2ui/v1.0" as const;
export const A2UI_BASIC_CATALOG_ID = "https://a2ui.org/specification/v1_0/catalogs/basic/catalog.json" as const;

export const A2UI_STANDARD_CATALOG_IDS: readonly string[] = [
  A2UI_BASIC_CATALOG_ID,
  "https://a2ui.org/catalogs/standard/v1.0",
  "https://a2ui.org/specification/v1.0/catalogs/basic/catalog.json",
  "https://a2ui.org/specification/v1_0/basic_catalog.json",
  "https://a2ui.org/specification/v1.0/basic_catalog.json",
  "https://a2ui.org/specification/v1_0/standard_catalog_definition.json",
  "https://a2ui.org/specification/v1.0/standard_catalog_definition.json",
  "org.a2ui/basic/v1.0",
];

const FORBIDDEN_PATH_KEYS: ReadonlySet<string> = new Set(["__proto__", "constructor", "prototype"]);
const ARRAY_INDEX_PATTERN = /^(0|[1-9]\d*)$/;
const STRUCTURAL_COMPONENT_KEYS: ReadonlySet<string> = new Set(["id", "component", "child", "children", "@catalogId"]);

const HTML_ESCAPE_MAP: Readonly<Record<string, string>> = {
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  '"': "&quot;",
  "'": "&#39;",
};

export type A2UIErrorCode =
  | "INVALID_MESSAGE"
  | "UNKNOWN_CATALOG"
  | "UNKNOWN_SURFACE"
  | "INVALID_COMPONENT"
  | "INVALID_PATH";

export interface A2UIError {
  readonly code: A2UIErrorCode;
  readonly message: string;
  readonly surfaceId?: string;
  readonly catalogId?: string;
  readonly componentId?: string;
  readonly path?: string;
}

export interface A2UIPathBinding {
  readonly "@path": string;
}

export interface A2UIComponent {
  readonly id: string;
  readonly component: string;
  readonly "@catalogId"?: string;
  readonly "@accessibility"?: Record<string, unknown>;
  readonly "@metadata"?: Record<string, unknown>;
  readonly "@checks"?: readonly Record<string, unknown>[];
  readonly child?: string;
  readonly children?: readonly string[] | Record<string, unknown>;
  readonly [prop: string]: unknown;
}

export interface A2UICreateSurfacePayload {
  readonly surfaceId: string;
  readonly catalogId?: string;
  readonly rootId?: string;
  readonly sendDataModel?: boolean;
  readonly theme?: Record<string, unknown>;
  readonly components?: readonly A2UIComponent[];
  readonly dataModel?: Record<string, unknown>;
}

export interface A2UIUpdateComponentsPayload {
  readonly surfaceId: string;
  readonly rootId?: string;
  readonly components: readonly A2UIComponent[];
}

export interface A2UIUpdateDataModelPayload {
  readonly surfaceId: string;
  /** RFC 6901 JSON Pointer path (`""` or `"/"` targets the root model). */
  readonly path?: string;
  /** Value to set/merge at `path`. `null` or `undefined` on a non-root path deletes the key. */
  readonly value?: unknown;
  /** Update mode: `"replace"` (default A2UI v1.0 upsert/replace) or `"merge"` (deep-merge objects). */
  readonly op?: "replace" | "merge";
}

export interface A2UIDeleteSurfacePayload {
  readonly surfaceId: string;
}

export type A2UIMessage =
  | { readonly version?: string; readonly createSurface: A2UICreateSurfacePayload }
  | { readonly version?: string; readonly updateComponents: A2UIUpdateComponentsPayload }
  | { readonly version?: string; readonly updateDataModel: A2UIUpdateDataModelPayload }
  | { readonly version?: string; readonly deleteSurface: A2UIDeleteSurfacePayload };

export interface A2UISurfaceState {
  readonly surfaceId: string;
  readonly catalogId: string;
  readonly rootId: string;
  readonly sendDataModel: boolean;
  readonly theme?: Readonly<Record<string, unknown>>;
  readonly components: ReadonlyMap<string, A2UIComponent>;
  readonly dataModel: Readonly<Record<string, unknown>>;
  readonly revision: number;
}

export interface A2UIProcessResult {
  readonly ok: boolean;
  readonly surfaceId?: string;
  readonly error?: A2UIError;
}

export interface A2UISurfaceStoreEvent {
  readonly type: "createSurface" | "updateComponents" | "updateDataModel" | "deleteSurface" | "error";
  readonly surfaceId?: string;
  readonly error?: A2UIError;
}

export type A2UISurfaceStoreListener = (
  surfaces: ReadonlyMap<string, A2UISurfaceState>,
  event: A2UISurfaceStoreEvent,
) => void;

export interface A2UISurfaceStoreOptions {
  /** Additional custom catalog IDs allowed alongside standard A2UI v1.0 catalog IDs. */
  readonly allowedCatalogIds?: Iterable<string>;
  /** Include built-in A2UI v1.0 standard catalog IDs. Defaults to `true`. */
  readonly includeStandardCatalogs?: boolean;
  /** Optional callback invoked whenever processing produces a structured `A2UIError`. */
  readonly onError?: (error: A2UIError) => void;
}

export interface A2UIActionInput {
  readonly surfaceId: string;
  readonly sourceComponentId: string;
  readonly name: string;
  readonly context?: Record<string, unknown>;
  readonly dataModel?: Readonly<Record<string, unknown>>;
  readonly userMessage?: string;
  readonly timestamp?: string;
  readonly metadata?: Record<string, unknown>;
}

export interface A2UIActionPayload {
  readonly version: typeof A2UI_PROTOCOL_VERSION;
  readonly action: {
    readonly name: string;
    readonly surfaceId: string;
    readonly sourceComponentId: string;
    readonly timestamp: string;
    readonly context: Record<string, unknown>;
    readonly userMessage?: string;
    readonly metadata?: Record<string, unknown>;
  };
}

export interface A2UIRenderNode {
  readonly id: string;
  readonly component: string;
  readonly catalogId: string;
  readonly props: Readonly<Record<string, unknown>>;
  readonly children: readonly A2UIRenderNode[];
}

/** Return `true` when `value` is an A2UI v1.0 `{"@path": "..."}` dynamic data binding. */
export function isA2UIPathBinding(value: unknown): value is A2UIPathBinding {
  if (!rpcObject(value)) {
    return false;
  }
  const keys = Object.keys(value);
  return keys.length === 1 && keys[0] === "@path" && typeof value["@path"] === "string";
}

/** Escape untrusted text for safe HTML text and attribute interpolation. */
export function escapeA2UIText(value: unknown): string {
  if (value === null || value === undefined) {
    return "";
  }
  return String(value).replace(/[&<>"']/g, (ch) => HTML_ESCAPE_MAP[ch] ?? ch);
}

function decodePointerSegments(pointer: string): string[] | null {
  if (pointer === "" || pointer === "/") {
    return [];
  }
  if (!pointer.startsWith("/")) {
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
    if (!rpcObject(current) || !Object.hasOwn(current, segment)) {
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
  if (rpcObject(value)) {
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

function cloneObjectSafe(obj: Readonly<Record<string, unknown>>): Record<string, unknown> {
  const cloned: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(obj)) {
    if (FORBIDDEN_PATH_KEYS.has(key)) {
      continue;
    }
    cloned[key] = deepCloneSafe(entry);
  }
  return cloned;
}

function deepCloneSafe(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => deepCloneSafe(item));
  }
  if (rpcObject(value)) {
    return cloneObjectSafe(value);
  }
  return value;
}

function deepMergeObjects(
  base: Readonly<Record<string, unknown>>,
  patch: Readonly<Record<string, unknown>>,
): Record<string, unknown> {
  const merged = cloneObjectSafe(base);
  for (const [key, value] of Object.entries(patch)) {
    if (FORBIDDEN_PATH_KEYS.has(key)) {
      continue;
    }
    const existing = merged[key];
    if (rpcObject(existing) && rpcObject(value)) {
      merged[key] = deepMergeObjects(existing, value);
    } else {
      merged[key] = deepCloneSafe(value);
    }
  }
  return merged;
}

function deleteAtPointer(
  root: Readonly<Record<string, unknown>>,
  segments: readonly string[],
): Record<string, unknown> {
  const cloned = cloneObjectSafe(root);
  let current: unknown = cloned;
  for (let i = 0; i < segments.length - 1; i += 1) {
    const segment = segments[i];
    if (segment === undefined) {
      return cloned;
    }
    if (Array.isArray(current)) {
      if (!ARRAY_INDEX_PATTERN.test(segment)) {
        return cloned;
      }
      const idx = Number(segment);
      if (idx >= current.length) {
        return cloned;
      }
      current = current[idx];
    } else if (rpcObject(current) && Object.hasOwn(current, segment)) {
      current = current[segment];
    } else {
      return cloned;
    }
  }
  const leaf = segments[segments.length - 1];
  if (leaf === undefined) {
    return cloned;
  }
  if (Array.isArray(current) && ARRAY_INDEX_PATTERN.test(leaf)) {
    const idx = Number(leaf);
    if (idx < current.length) {
      current.splice(idx, 1);
    }
  } else if (rpcObject(current) && Object.hasOwn(current, leaf)) {
    delete current[leaf];
  }
  return cloned;
}

function descendOrCreateContainer(container: unknown, segment: string): unknown {
  if (Array.isArray(container)) {
    if (!ARRAY_INDEX_PATTERN.test(segment)) {
      return null;
    }
    const idx = Number(segment);
    const next = container[idx];
    if (rpcObject(next) || Array.isArray(next)) {
      return next;
    }
    const created: Record<string, unknown> = {};
    container[idx] = created;
    return created;
  }
  if (rpcObject(container)) {
    const next = Object.hasOwn(container, segment) ? container[segment] : undefined;
    if (rpcObject(next) || Array.isArray(next)) {
      return next;
    }
    const created: Record<string, unknown> = {};
    container[segment] = created;
    return created;
  }
  return null;
}

function mergeOrCloneValue(existing: unknown, incoming: unknown, mode: "replace" | "merge"): unknown {
  if (mode === "merge" && rpcObject(existing) && rpcObject(incoming)) {
    return deepMergeObjects(existing, incoming);
  }
  return deepCloneSafe(incoming);
}

function writeLeafValue(target: unknown, leaf: string, value: unknown, mode: "replace" | "merge"): void {
  if (Array.isArray(target)) {
    if (leaf === "-") {
      target.push(deepCloneSafe(value));
    } else if (ARRAY_INDEX_PATTERN.test(leaf)) {
      const idx = Number(leaf);
      target[idx] = mergeOrCloneValue(target[idx], value, mode);
    }
    return;
  }
  if (rpcObject(target)) {
    const existing = Object.hasOwn(target, leaf) ? target[leaf] : undefined;
    target[leaf] = mergeOrCloneValue(existing, value, mode);
  }
}

function upsertAtPointer(
  root: Readonly<Record<string, unknown>>,
  segments: readonly string[],
  value: unknown,
  mode: "replace" | "merge",
): Record<string, unknown> {
  const cloned = cloneObjectSafe(root);
  let current: unknown = cloned;

  for (let i = 0; i < segments.length - 1; i += 1) {
    const segment = segments[i];
    if (segment === undefined) {
      return cloned;
    }
    current = descendOrCreateContainer(current, segment);
    if (current === null) {
      return cloned;
    }
  }

  const leaf = segments[segments.length - 1];
  if (leaf !== undefined) {
    writeLeafValue(current, leaf, value, mode);
  }
  return cloned;
}

function parseComponent(raw: unknown): A2UIComponent | null {
  if (!rpcObject(raw) || typeof raw.id !== "string" || raw.id.length === 0) {
    return null;
  }
  if (typeof raw.component !== "string" || raw.component.length === 0) {
    return null;
  }
  const cloned = cloneObjectSafe(raw);
  return {
    ...cloned,
    id: raw.id,
    component: raw.component,
    ...(typeof raw["@catalogId"] === "string" ? { "@catalogId": raw["@catalogId"] } : {}),
    ...(typeof raw.child === "string" ? { child: raw.child } : {}),
  };
}

function resolveDefaultRootId(
  explicitRootId: string | undefined,
  components: ReadonlyMap<string, A2UIComponent>,
  fallbackRootId = "root",
): string {
  if (explicitRootId && explicitRootId.length > 0) {
    return explicitRootId;
  }
  if (components.has(fallbackRootId)) {
    return fallbackRootId;
  }
  if (components.has("root")) {
    return "root";
  }
  const firstKey = components.keys().next().value;
  return typeof firstKey === "string" ? firstKey : fallbackRootId;
}

/** Zero-dependency reactive A2UI v1.0 surface processor and state store. */
export class A2UISurfaceStore {
  private readonly allowedCatalogIds: Set<string>;
  private readonly onErrorCallback?: (error: A2UIError) => void;
  private readonly surfaces = new Map<string, A2UISurfaceState>();
  private readonly listeners = new Set<A2UISurfaceStoreListener>();
  private lastError?: A2UIError;

  constructor(options: A2UISurfaceStoreOptions = {}) {
    this.allowedCatalogIds = new Set<string>(
      options.includeStandardCatalogs === false ? [] : A2UI_STANDARD_CATALOG_IDS,
    );
    if (options.allowedCatalogIds) {
      for (const id of options.allowedCatalogIds) {
        if (typeof id === "string" && id.length > 0) {
          this.allowedCatalogIds.add(id);
        }
      }
    }
    this.onErrorCallback = options.onError;
  }

  /** Return `true` if `catalogId` is permitted by this store's catalog allowlist. */
  isCatalogAllowed(catalogId: string): boolean {
    return this.allowedCatalogIds.has(catalogId);
  }

  /** Return the immutable state snapshot for `surfaceId`, if present. */
  getSurface(surfaceId: string): A2UISurfaceState | undefined {
    return this.surfaces.get(surfaceId);
  }

  /** Return a readonly snapshot map of all active surfaces. */
  getSurfaces(): ReadonlyMap<string, A2UISurfaceState> {
    return new Map(this.surfaces);
  }

  /** Return all currently active surface IDs. */
  listSurfaceIds(): string[] {
    return Array.from(this.surfaces.keys());
  }

  /** Return the most recent structured `A2UIError` produced by this store, if any. */
  getLastError(): A2UIError | undefined {
    return this.lastError;
  }

  /** Resolve a `{"@path": ...}` binding or value against a specific surface's data model. */
  resolveBinding(surfaceId: string, binding: unknown, fallback?: unknown): unknown {
    const surface = this.surfaces.get(surfaceId);
    if (!surface) {
      return isA2UIPathBinding(binding) ? fallback : binding;
    }
    return resolveA2UIBinding(binding, surface.dataModel, fallback);
  }

  /** Subscribe to surface state mutations and errors; returns an unsubscribe closure. */
  subscribe(listener: A2UISurfaceStoreListener): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  /** Clear all surfaces and reset `lastError`. */
  clear(): void {
    this.surfaces.clear();
    this.lastError = undefined;
  }

  /** Process a batch of A2UI v1.0 messages sequentially without throwing uncaught exceptions. */
  processMessages(messages: Iterable<A2UIMessage | unknown>): A2UIProcessResult[] {
    const results: A2UIProcessResult[] = [];
    for (const message of messages) {
      results.push(this.processMessage(message));
    }
    return results;
  }

  /** Process a single A2UI v1.0 message (`createSurface`, `updateComponents`, `updateDataModel`, `deleteSurface`). */
  processMessage(message: A2UIMessage | unknown): A2UIProcessResult {
    if (!rpcObject(message)) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "A2UI message must be a JSON object",
      });
    }

    if ("createSurface" in message && message.createSurface !== undefined) {
      return this.handleCreateSurface(message.createSurface);
    }
    if ("updateComponents" in message && message.updateComponents !== undefined) {
      return this.handleUpdateComponents(message.updateComponents);
    }
    if ("updateDataModel" in message && message.updateDataModel !== undefined) {
      return this.handleUpdateDataModel(message.updateDataModel);
    }
    if ("deleteSurface" in message && message.deleteSurface !== undefined) {
      return this.handleDeleteSurface(message.deleteSurface);
    }

    return this.recordError({
      code: "INVALID_MESSAGE",
      message: "Unsupported or missing A2UI message operation",
    });
  }

  private handleCreateSurface(raw: unknown): A2UIProcessResult {
    if (!rpcObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "createSurface requires a non-empty surfaceId",
      });
    }

    const surfaceId = raw.surfaceId;
    const catalogId =
      typeof raw.catalogId === "string" && raw.catalogId.length > 0 ? raw.catalogId : A2UI_BASIC_CATALOG_ID;
    if (raw.catalogId !== undefined && typeof raw.catalogId !== "string") {
      return this.recordError({
        code: "UNKNOWN_CATALOG",
        message: "createSurface catalogId must be a string",
        surfaceId,
      });
    }
    if (!this.isCatalogAllowed(catalogId)) {
      return this.recordError({
        code: "UNKNOWN_CATALOG",
        message: `Unknown A2UI catalogId: ${catalogId}`,
        surfaceId,
        catalogId,
      });
    }

    const components = new Map<string, A2UIComponent>();
    if (raw.components !== undefined) {
      const error = this.validateAndCollectComponents(surfaceId, raw.components, components);
      if (error) {
        return this.recordError(error);
      }
    }

    let dataModel: Record<string, unknown> = {};
    if (raw.dataModel !== undefined) {
      if (!rpcObject(raw.dataModel)) {
        return this.recordError({
          code: "INVALID_MESSAGE",
          message: "createSurface dataModel must be a JSON object",
          surfaceId,
        });
      }
      dataModel = cloneObjectSafe(raw.dataModel);
    }

    const previous = this.surfaces.get(surfaceId);
    const explicitRoot = typeof raw.rootId === "string" ? raw.rootId : undefined;
    const state: A2UISurfaceState = {
      surfaceId,
      catalogId,
      rootId: resolveDefaultRootId(explicitRoot, components),
      sendDataModel: raw.sendDataModel === true,
      ...(rpcObject(raw.theme) ? { theme: cloneObjectSafe(raw.theme) } : {}),
      components,
      dataModel,
      revision: (previous?.revision ?? 0) + 1,
    };

    this.surfaces.set(surfaceId, state);
    this.notify({ type: "createSurface", surfaceId });
    return { ok: true, surfaceId };
  }

  private handleUpdateComponents(raw: unknown): A2UIProcessResult {
    if (!rpcObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "updateComponents requires a non-empty surfaceId",
      });
    }
    const surfaceId = raw.surfaceId;
    const existing = this.surfaces.get(surfaceId);
    if (!existing) {
      return this.recordError({
        code: "UNKNOWN_SURFACE",
        message: `Unknown A2UI surfaceId: ${surfaceId}`,
        surfaceId,
      });
    }

    const nextComponents = new Map<string, A2UIComponent>(existing.components);
    const error = this.validateAndCollectComponents(surfaceId, raw.components, nextComponents);
    if (error) {
      return this.recordError(error);
    }

    const explicitRoot = typeof raw.rootId === "string" ? raw.rootId : undefined;
    const nextState: A2UISurfaceState = {
      ...existing,
      rootId: resolveDefaultRootId(explicitRoot, nextComponents, existing.rootId),
      components: nextComponents,
      revision: existing.revision + 1,
    };

    this.surfaces.set(surfaceId, nextState);
    this.notify({ type: "updateComponents", surfaceId });
    return { ok: true, surfaceId };
  }

  private handleUpdateDataModel(raw: unknown): A2UIProcessResult {
    if (!rpcObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "updateDataModel requires a non-empty surfaceId",
      });
    }
    const surfaceId = raw.surfaceId;
    const existing = this.surfaces.get(surfaceId);
    if (!existing) {
      return this.recordError({
        code: "UNKNOWN_SURFACE",
        message: `Unknown A2UI surfaceId: ${surfaceId}`,
        surfaceId,
      });
    }

    const rawPath = raw.path === undefined ? "" : raw.path;
    if (typeof rawPath !== "string") {
      return this.recordError({
        code: "INVALID_PATH",
        message: "updateDataModel path must be a JSON Pointer string",
        surfaceId,
      });
    }
    const segments = decodePointerSegments(rawPath);
    if (segments === null) {
      return this.recordError({
        code: "INVALID_PATH",
        message: `Invalid JSON Pointer path: ${rawPath}`,
        surfaceId,
        path: rawPath,
      });
    }

    const mode: "replace" | "merge" = raw.op === "merge" ? "merge" : "replace";
    const outcome = this.applyDataModelUpdate(existing.dataModel, segments, raw.value, mode, surfaceId);
    if (!outcome.ok) {
      return this.recordError(outcome.error);
    }

    const nextState: A2UISurfaceState = {
      ...existing,
      dataModel: outcome.dataModel,
      revision: existing.revision + 1,
    };
    this.surfaces.set(surfaceId, nextState);
    this.notify({ type: "updateDataModel", surfaceId });
    return { ok: true, surfaceId };
  }

  private applyDataModelUpdate(
    current: Readonly<Record<string, unknown>>,
    segments: readonly string[],
    value: unknown,
    mode: "replace" | "merge",
    surfaceId: string,
  ): { ok: true; dataModel: Record<string, unknown> } | { ok: false; error: A2UIError } {
    if (segments.length === 0) {
      if (value === null || value === undefined) {
        return { ok: true, dataModel: mode === "merge" ? cloneObjectSafe(current) : {} };
      }
      if (!rpcObject(value)) {
        return {
          ok: false,
          error: {
            code: "INVALID_MESSAGE",
            message: "Root updateDataModel value must be a JSON object or null",
            surfaceId,
          },
        };
      }
      return {
        ok: true,
        dataModel: mode === "merge" ? deepMergeObjects(current, value) : cloneObjectSafe(value),
      };
    }

    if (value === null || value === undefined) {
      return { ok: true, dataModel: deleteAtPointer(current, segments) };
    }
    return { ok: true, dataModel: upsertAtPointer(current, segments, value, mode) };
  }

  private handleDeleteSurface(raw: unknown): A2UIProcessResult {
    if (!rpcObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "deleteSurface requires a non-empty surfaceId",
      });
    }
    const surfaceId = raw.surfaceId;
    this.surfaces.delete(surfaceId);
    this.notify({ type: "deleteSurface", surfaceId });
    return { ok: true, surfaceId };
  }

  private validateAndCollectComponents(
    surfaceId: string,
    rawComponents: unknown,
    target: Map<string, A2UIComponent>,
  ): A2UIError | null {
    if (!Array.isArray(rawComponents)) {
      return {
        code: "INVALID_COMPONENT",
        message: "components must be an array",
        surfaceId,
      };
    }
    const parsed: A2UIComponent[] = [];
    for (const item of rawComponents) {
      const comp = parseComponent(item);
      if (!comp) {
        return {
          code: "INVALID_COMPONENT",
          message: "Each A2UI component requires non-empty string id and component fields",
          surfaceId,
        };
      }
      const overrideCatalog = comp["@catalogId"];
      if (overrideCatalog !== undefined) {
        if (typeof overrideCatalog !== "string" || !this.isCatalogAllowed(overrideCatalog)) {
          return {
            code: "UNKNOWN_CATALOG",
            message: `Unknown A2UI component @catalogId: ${String(overrideCatalog)}`,
            surfaceId,
            catalogId: typeof overrideCatalog === "string" ? overrideCatalog : undefined,
            componentId: comp.id,
          };
        }
      }
      parsed.push(comp);
    }
    for (const comp of parsed) {
      target.set(comp.id, comp);
    }
    return null;
  }

  private recordError(error: A2UIError): A2UIProcessResult {
    this.lastError = error;
    this.onErrorCallback?.(error);
    this.notify({ type: "error", surfaceId: error.surfaceId, error });
    return { ok: false, surfaceId: error.surfaceId, error };
  }

  private notify(event: A2UISurfaceStoreEvent): void {
    if (this.listeners.size === 0) {
      return;
    }
    const snapshot = this.getSurfaces();
    for (const listener of Array.from(this.listeners)) {
      listener(snapshot, event);
    }
  }
}

function resolveChildIds(component: A2UIComponent): string[] {
  const ids: string[] = [];
  if (typeof component.child === "string" && component.child.length > 0) {
    ids.push(component.child);
  }
  if (Array.isArray(component.children)) {
    for (const childId of component.children) {
      if (typeof childId === "string" && childId.length > 0) {
        ids.push(childId);
      }
    }
  } else if (rpcObject(component.children) && Array.isArray(component.children.explicitList)) {
    for (const childId of component.children.explicitList) {
      if (typeof childId === "string" && childId.length > 0) {
        ids.push(childId);
      }
    }
  }
  return ids;
}

function projectComponentNode(
  surface: A2UISurfaceState,
  componentId: string,
  visited: Set<string>,
): A2UIRenderNode | null {
  if (visited.has(componentId)) {
    return null;
  }
  const component = surface.components.get(componentId);
  if (!component) {
    return null;
  }
  visited.add(componentId);

  const props: Record<string, unknown> = {};
  for (const [key, rawValue] of Object.entries(component)) {
    if (STRUCTURAL_COMPONENT_KEYS.has(key) || FORBIDDEN_PATH_KEYS.has(key)) {
      continue;
    }
    const resolved = resolveA2UIBinding(rawValue, surface.dataModel);
    if (resolved !== undefined) {
      props[key] = resolved;
    }
  }

  const children: A2UIRenderNode[] = [];
  for (const childId of resolveChildIds(component)) {
    const childNode = projectComponentNode(surface, childId, visited);
    if (childNode) {
      children.push(childNode);
    }
  }
  visited.delete(componentId);

  return {
    id: component.id,
    component: component.component,
    catalogId: typeof component["@catalogId"] === "string" ? component["@catalogId"] : surface.catalogId,
    props,
    children,
  };
}

/**
 * Project an `A2UISurfaceState` into a framework-agnostic tree of resolved `A2UIRenderNode`s
 * suitable for React, Vue, Svelte, or DOM renderers.
 */
export function projectA2UISurface(surface: A2UISurfaceState, rootId?: string): A2UIRenderNode | null {
  const targetRoot = rootId ?? surface.rootId;
  return projectComponentNode(surface, targetRoot, new Set<string>());
}

function sanitizeUrl(raw: unknown): string | null {
  if (typeof raw !== "string") {
    return null;
  }
  const trimmed = raw.trim();
  if (!trimmed) {
    return null;
  }
  if (trimmed.startsWith("/") || trimmed.startsWith("#")) {
    return trimmed;
  }
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol === "https:" || parsed.protocol === "http:") {
      return parsed.toString();
    }
  } catch {
    return null;
  }
  return null;
}

function renderTableHtml(node: A2UIRenderNode, baseAttrs: string): string {
  const columns = Array.isArray(node.props.columns) ? node.props.columns : [];
  const rows = Array.isArray(node.props.rows) ? node.props.rows : [];
  const headerCells = columns.map((col) => `<th>${escapeA2UIText(col)}</th>`).join("");
  const bodyRows = rows
    .map((row) => {
      if (Array.isArray(row)) {
        return `<tr>${row.map((cell) => `<td>${escapeA2UIText(cell)}</td>`).join("")}</tr>`;
      }
      if (rpcObject(row) && columns.length > 0) {
        return `<tr>${columns.map((col) => `<td>${escapeA2UIText(row[String(col)])}</td>`).join("")}</tr>`;
      }
      return `<tr><td>${escapeA2UIText(row)}</td></tr>`;
    })
    .join("");
  const thead = headerCells ? `<thead><tr>${headerCells}</tr></thead>` : "";
  return `<table${baseAttrs}>${thead}<tbody>${bodyRows}</tbody></table>`;
}

function renderNodeToHtml(node: A2UIRenderNode): string {
  const idAttr = escapeA2UIText(node.id);
  const compAttr = escapeA2UIText(node.component);
  const baseAttrs = ` data-a2ui-id="${idAttr}" data-a2ui-component="${compAttr}"`;
  const childrenHtml = node.children.map((child) => renderNodeToHtml(child)).join("");

  switch (node.component) {
    case "Text": {
      const text = escapeA2UIText(node.props.text ?? node.props.content ?? "");
      return `<p${baseAttrs}>${text}${childrenHtml}</p>`;
    }
    case "Button": {
      const label = escapeA2UIText(node.props.label ?? node.props.text ?? "");
      return `<button type="button"${baseAttrs}>${label}${childrenHtml}</button>`;
    }
    case "Metric": {
      const label = escapeA2UIText(node.props.label ?? "");
      const value = escapeA2UIText(node.props.value ?? "");
      return `<div${baseAttrs}><span>${label}</span><strong>${value}</strong>${childrenHtml}</div>`;
    }
    case "Card": {
      const title = node.props.title !== undefined ? `<header>${escapeA2UIText(node.props.title)}</header>` : "";
      return `<section${baseAttrs}>${title}${childrenHtml}</section>`;
    }
    case "Table":
      return renderTableHtml(node, baseAttrs);
    case "Form":
      return `<form${baseAttrs}>${childrenHtml}</form>`;
    case "TextField": {
      const label = node.props.label !== undefined ? `<span>${escapeA2UIText(node.props.label)}</span>` : "";
      const val = escapeA2UIText(node.props.value ?? node.props.text ?? "");
      return `<label${baseAttrs}>${label}<input type="text" value="${val}" /></label>`;
    }
    case "Image": {
      const safeSrc = sanitizeUrl(node.props.url ?? node.props.src);
      const alt = escapeA2UIText(node.props.alt ?? "");
      return safeSrc
        ? `<img${baseAttrs} src="${escapeA2UIText(safeSrc)}" alt="${alt}" />`
        : `<div${baseAttrs}>${alt}</div>`;
    }
    case "Divider":
      return `<hr${baseAttrs} />`;
    default: {
      const text = node.props.text !== undefined ? escapeA2UIText(node.props.text) : "";
      return `<div${baseAttrs}>${text}${childrenHtml}</div>`;
    }
  }
}

/** Render an `A2UISurfaceState` to an HTML-escaped markup string safe from script injection. */
export function renderA2UISurfaceToHtml(surface: A2UISurfaceState, rootId?: string): string {
  const root = projectA2UISurface(surface, rootId);
  if (!root) {
    return "";
  }
  const surfaceAttr = escapeA2UIText(surface.surfaceId);
  const catalogAttr = escapeA2UIText(surface.catalogId);
  return `<div data-a2ui-surface="${surfaceAttr}" data-a2ui-catalog="${catalogAttr}">${renderNodeToHtml(root)}</div>`;
}
