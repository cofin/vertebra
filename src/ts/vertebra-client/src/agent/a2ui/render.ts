import { isPlainObject } from "../../internal/http";
import { isSingleSlashRelative } from "../../internal/url";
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
  } else if (isPlainObject(component.children) && Array.isArray(component.children.explicitList)) {
    for (const childId of component.children.explicitList) {
      if (typeof childId === "string" && childId.length > 0) {
        ids.push(childId);
      }
    }
  }
  return ids;
}

const MAX_PROJECTED_NODES = 4096;
const MAX_PROJECTED_DEPTH = 64;

interface ProjectionBudget {
  visits: number;
  exceeded: boolean;
}

function projectComponentNode(
  surface: A2UISurfaceState,
  componentId: string,
  ancestors: Set<string>,
  depth: number,
  budget: ProjectionBudget,
): A2UIRenderNode | null {
  if (budget.exceeded) {
    return null;
  }
  if (ancestors.has(componentId)) {
    return null;
  }
  if (depth > MAX_PROJECTED_DEPTH) {
    budget.exceeded = true;
    return null;
  }
  budget.visits += 1;
  if (budget.visits > MAX_PROJECTED_NODES) {
    budget.exceeded = true;
    return null;
  }

  const component = surface.components.get(componentId);
  if (!component) {
    return null;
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

  const children: A2UIRenderNode[] = [];
  for (const childId of resolveChildIds(component)) {
    const childNode = projectComponentNode(surface, childId, ancestors, depth + 1, budget);
    if (budget.exceeded) {
      ancestors.delete(componentId);
      return null;
    }
    if (childNode) {
      children.push(childNode);
    }
  }
  ancestors.delete(componentId);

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
  const budget: ProjectionBudget = { visits: 0, exceeded: false };
  const node = projectComponentNode(surface, targetRoot, new Set<string>(), 1, budget);
  return budget.exceeded ? null : node;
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
      if (isPlainObject(row) && columns.length > 0) {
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
