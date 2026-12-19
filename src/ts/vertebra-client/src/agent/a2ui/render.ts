import { isSingleSlashRelative } from "../../internal/url";
import { rpcObject } from "../json";
import { resolveA2UIBinding } from "./pointer";
import {
  type A2UIComponent,
  type A2UIRenderNode,
  type A2UISurfaceState,
  FORBIDDEN_PATH_KEYS,
  STRUCTURAL_COMPONENT_KEYS,
} from "./types";

const HTML_ESCAPE_MAP: Readonly<Record<string, string>> = {
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  '"': "&quot;",
  "'": "&#39;",
};

/** Escape untrusted text for safe HTML text and attribute interpolation. */
export function escapeA2UIText(value: unknown): string {
  if (value === null || value === undefined) {
    return "";
  }
  return String(value).replace(/[&<>"']/g, (ch) => HTML_ESCAPE_MAP[ch] ?? ch);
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

const MAX_PROJECTED_NODES = 10_000;

interface ProjectionResult {
  readonly node: A2UIRenderNode | null;
  readonly hasCycle: boolean;
}

function projectComponentNode(
  surface: A2UISurfaceState,
  componentId: string,
  ancestors: Set<string>,
  memo: Map<string, A2UIRenderNode | null>,
  budget: { remaining: number },
): ProjectionResult {
  if (ancestors.has(componentId)) {
    return { node: null, hasCycle: true };
  }
  if (memo.has(componentId)) {
    return { node: memo.get(componentId) ?? null, hasCycle: false };
  }
  if (budget.remaining <= 0) {
    return { node: null, hasCycle: false };
  }
  budget.remaining -= 1;

  const component = surface.components.get(componentId);
  if (!component) {
    memo.set(componentId, null);
    return { node: null, hasCycle: false };
  }
  ancestors.add(componentId);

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

  let subtreeHasCycle = false;
  const children: A2UIRenderNode[] = [];
  for (const childId of resolveChildIds(component)) {
    const childResult = projectComponentNode(surface, childId, ancestors, memo, budget);
    if (childResult.hasCycle) {
      subtreeHasCycle = true;
    }
    if (childResult.node) {
      children.push(childResult.node);
    }
  }
  ancestors.delete(componentId);

  const node: A2UIRenderNode = {
    id: component.id,
    component: component.component,
    catalogId: typeof component["@catalogId"] === "string" ? component["@catalogId"] : surface.catalogId,
    props,
    children,
  };
  if (!subtreeHasCycle && budget.remaining > 0) {
    memo.set(componentId, node);
  }
  return { node, hasCycle: subtreeHasCycle };
}

/**
 * Project an `A2UISurfaceState` into a framework-agnostic tree of resolved `A2UIRenderNode`s
 * suitable for React, Vue, Svelte, or DOM renderers.
 */
export function projectA2UISurface(surface: A2UISurfaceState, rootId?: string): A2UIRenderNode | null {
  const targetRoot = rootId ?? surface.rootId;
  return projectComponentNode(surface, targetRoot, new Set<string>(), new Map<string, A2UIRenderNode | null>(), {
    remaining: MAX_PROJECTED_NODES,
  }).node;
}

function sanitizeUrl(raw: unknown): string | null {
  if (typeof raw !== "string") {
    return null;
  }
  const trimmed = raw.trim();
  if (!trimmed) {
    return null;
  }
  if (isSingleSlashRelative(trimmed) || trimmed.startsWith("#")) {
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
        return `<tr>${columns
          .map((col) => {
            const key = String(col);
            const cell = Object.hasOwn(row, key) ? row[key] : undefined;
            return `<td>${escapeA2UIText(cell)}</td>`;
          })
          .join("")}</tr>`;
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
