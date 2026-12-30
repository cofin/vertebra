import { isPlainObject } from "../../internal/http";
import {
  applyPointerUpdate,
  cloneObjectSafe,
  decodePointerSegments,
  deepMergeObjects,
  isA2UIPathBinding,
  resolveA2UIBinding,
} from "./pointer";
import {
  A2UI_BASIC_CATALOG_ID,
  A2UI_PROTOCOL_VERSION,
  A2UI_STANDARD_CATALOG_IDS,
  type A2UIComponent,
  type A2UIError,
  type A2UIMessage,
  type A2UIProcessResult,
  type A2UISurfaceState,
  type A2UISurfaceStoreEvent,
  type A2UISurfaceStoreListener,
  type A2UISurfaceStoreOptions,
} from "./types";

function parseComponent(raw: unknown): A2UIComponent | null {
  if (!isPlainObject(raw) || typeof raw.id !== "string" || raw.id.length === 0) {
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

const DEFAULT_MAX_SURFACES = 64;
const DEFAULT_MAX_COMPONENTS_PER_SURFACE = 1024;
const A2UI_OPERATIONS = ["createSurface", "updateComponents", "updateDataModel", "deleteSurface"] as const;

/** Zero-dependency reactive A2UI v1.0 surface processor and state store. */
export class A2UISurfaceStore {
  private readonly allowedCatalogIds: Set<string>;
  private readonly maxSurfaces: number;
  private readonly maxComponentsPerSurface: number;
  private readonly onErrorCallback?: (error: A2UIError) => void;
  private readonly surfaces = new Map<string, A2UISurfaceState>();
  private surfacesSnapshot: ReadonlyMap<string, A2UISurfaceState> | null = null;
  private readonly listeners = new Set<A2UISurfaceStoreListener>();
  private lastError?: A2UIError;

  constructor(options: A2UISurfaceStoreOptions = {}) {
    const maxSurfaces = options.maxSurfaces ?? DEFAULT_MAX_SURFACES;
    const maxComponentsPerSurface = options.maxComponentsPerSurface ?? DEFAULT_MAX_COMPONENTS_PER_SURFACE;
    if (!Number.isInteger(maxSurfaces) || maxSurfaces < 1) {
      throw new RangeError("maxSurfaces must be a positive integer");
    }
    if (!Number.isInteger(maxComponentsPerSurface) || maxComponentsPerSurface < 1) {
      throw new RangeError("maxComponentsPerSurface must be a positive integer");
    }
    this.maxSurfaces = maxSurfaces;
    this.maxComponentsPerSurface = maxComponentsPerSurface;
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
    if (this.surfacesSnapshot === null) {
      this.surfacesSnapshot = new Map(this.surfaces);
    }
    return this.surfacesSnapshot;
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
    this.surfacesSnapshot = null;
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
    if (!isPlainObject(message)) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "A2UI message must be a JSON object",
      });
    }
    if ("version" in message && message.version !== undefined && message.version !== A2UI_PROTOCOL_VERSION) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: `Unsupported A2UI protocol version: ${String(message.version)}`,
      });
    }

    let operation: (typeof A2UI_OPERATIONS)[number] | undefined;
    let operationCount = 0;
    for (const candidate of A2UI_OPERATIONS) {
      if (candidate in message && message[candidate] !== undefined) {
        operationCount += 1;
        operation = candidate;
        if (operationCount > 1) break;
      }
    }
    if (operationCount !== 1 || operation === undefined) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "A2UI message must specify exactly one operation",
      });
    }

    switch (operation) {
      case "createSurface":
        return this.handleCreateSurface(message.createSurface);
      case "updateComponents":
        return this.handleUpdateComponents(message.updateComponents);
      case "updateDataModel":
        return this.handleUpdateDataModel(message.updateDataModel);
      case "deleteSurface":
        return this.handleDeleteSurface(message.deleteSurface);
    }
  }

  private handleCreateSurface(raw: unknown): A2UIProcessResult {
    if (!isPlainObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "createSurface requires a non-empty surfaceId",
      });
    }

    const surfaceId = raw.surfaceId;
    if (!this.surfaces.has(surfaceId) && this.surfaces.size >= this.maxSurfaces) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "A2UI maxSurfaces limit exceeded",
        surfaceId,
      });
    }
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
      if (!isPlainObject(raw.dataModel)) {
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
      ...(isPlainObject(raw.theme) ? { theme: cloneObjectSafe(raw.theme) } : {}),
      components,
      dataModel,
      revision: (previous?.revision ?? 0) + 1,
    };

    this.surfaces.set(surfaceId, state);
    this.surfacesSnapshot = null;
    this.notify({ type: "createSurface", surfaceId });
    return { ok: true, surfaceId };
  }

  private handleUpdateComponents(raw: unknown): A2UIProcessResult {
    if (!isPlainObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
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
    this.surfacesSnapshot = null;
    this.notify({ type: "updateComponents", surfaceId });
    return { ok: true, surfaceId };
  }

  private handleUpdateDataModel(raw: unknown): A2UIProcessResult {
    if (!isPlainObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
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
    const outcome = this.applyDataModelUpdate(existing.dataModel, segments, raw.value, mode, surfaceId, rawPath);
    if (!outcome.ok) {
      return this.recordError(outcome.error);
    }

    const nextState: A2UISurfaceState = {
      ...existing,
      dataModel: outcome.dataModel,
      revision: existing.revision + 1,
    };
    this.surfaces.set(surfaceId, nextState);
    this.surfacesSnapshot = null;
    this.notify({ type: "updateDataModel", surfaceId });
    return { ok: true, surfaceId };
  }

  private applyDataModelUpdate(
    current: Readonly<Record<string, unknown>>,
    segments: readonly string[],
    value: unknown,
    mode: "replace" | "merge",
    surfaceId: string,
    rawPath: string,
  ): { ok: true; dataModel: Record<string, unknown> } | { ok: false; error: A2UIError } {
    if (segments.length === 0) {
      if (value === null || value === undefined) {
        return { ok: true, dataModel: mode === "merge" ? current : {} };
      }
      if (!isPlainObject(value)) {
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

    const updateMode = value === null || value === undefined ? "delete" : mode;
    const outcome = applyPointerUpdate(current, segments, value, updateMode);
    if (!outcome.ok) {
      return {
        ok: false,
        error: {
          code: "INVALID_PATH",
          message: `Invalid JSON Pointer path: ${rawPath}`,
          surfaceId,
          path: rawPath,
        },
      };
    }
    return { ok: true, dataModel: outcome.dataModel };
  }

  private handleDeleteSurface(raw: unknown): A2UIProcessResult {
    if (!isPlainObject(raw) || typeof raw.surfaceId !== "string" || raw.surfaceId.length === 0) {
      return this.recordError({
        code: "INVALID_MESSAGE",
        message: "deleteSurface requires a non-empty surfaceId",
      });
    }
    const surfaceId = raw.surfaceId;
    if (!this.surfaces.has(surfaceId)) {
      return this.recordError({
        code: "UNKNOWN_SURFACE",
        message: `Unknown A2UI surfaceId: ${surfaceId}`,
        surfaceId,
      });
    }
    this.surfaces.delete(surfaceId);
    this.surfacesSnapshot = null;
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
    let uniqueCount = target.size;
    let addedIds: Set<string> | null = null;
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
      if (!target.has(comp.id) && (addedIds === null || !addedIds.has(comp.id))) {
        uniqueCount += 1;
        if (uniqueCount > this.maxComponentsPerSurface) {
          return {
            code: "INVALID_MESSAGE",
            message: "A2UI maxComponentsPerSurface limit exceeded",
            surfaceId,
            componentId: comp.id,
          };
        }
        addedIds ??= new Set<string>();
        addedIds.add(comp.id);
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
    const size = this.listeners.size;
    if (size === 0) {
      return;
    }
    const snapshot = this.getSurfaces();
    if (size === 1) {
      this.listeners.values().next().value?.(snapshot, event);
      return;
    }
    for (const listener of Array.from(this.listeners)) {
      listener(snapshot, event);
    }
  }
}
