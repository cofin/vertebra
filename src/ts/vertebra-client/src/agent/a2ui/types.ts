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

export const FORBIDDEN_PATH_KEYS: ReadonlySet<string> = new Set(["__proto__", "constructor", "prototype"]);
export const ARRAY_INDEX_PATTERN = /^(0|[1-9]\d*)$/;
export const STRUCTURAL_COMPONENT_KEYS: ReadonlySet<string> = new Set([
  "id",
  "component",
  "child",
  "children",
  "@catalogId",
  "@accessibility",
  "@metadata",
  "@checks",
]);

export type A2UIErrorCode =
  "INVALID_MESSAGE" | "UNKNOWN_CATALOG" | "UNKNOWN_SURFACE" | "INVALID_COMPONENT" | "INVALID_PATH";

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
  /** Maximum unique surfaces retained by the store. Positive integer, defaults to `64`. */
  readonly maxSurfaces?: number;
  /** Maximum unique components retained per surface. Positive integer, defaults to `1024`. */
  readonly maxComponentsPerSurface?: number;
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
