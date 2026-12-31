"""Self-contained XSS-safe SEP-1865 ``ui://`` HTML fallback renderer for ``Surface`` trees.

Projects native ``msgspec`` ``Surface`` definitions into static HTML5 documents with
strict HTML escaping, safe URL scheme sanitization, and RFC 6901 ``A2UIBinding``
resolution so MCP clients supporting only SEP-1865 render rich fallback views safely.
"""

import html
import re
from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import urlsplit

from vertebra.agent.ui.builder import (
    A2UIBinding,
    Button,
    Card,
    Column,
    Form,
    FormField,
    Metric,
    Row,
    Surface,
    Table,
    Tabs,
    Text,
    UIComponent,
)
from vertebra.utils.serializers import encode_json

__all__ = (
    "escape_html",
    "render_sep1865_html",
    "resolve_binding",
    "resolve_json_pointer",
    "sanitize_url",
)

_FORBIDDEN_PATH_KEYS: frozenset[str] = frozenset({"__proto__", "constructor", "prototype"})
_SAFE_URL_SCHEMES: frozenset[str] = frozenset({"http", "https", "mailto"})
_SAFE_CSS_GAP_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)?(?:px|rem|em|%)$")
_ARRAY_INDEX_RE = re.compile(r"^(?:0|[1-9][0-9]*)$")
_MISSING = object()
_ALIGN_ITEMS_MAP: dict[str, str] = {
    "start": "flex-start",
    "center": "center",
    "end": "flex-end",
    "stretch": "stretch",
}
_JUSTIFY_CONTENT_MAP: dict[str, str] = {
    "start": "flex-start",
    "center": "center",
    "end": "flex-end",
    "between": "space-between",
    "around": "space-around",
}

_BASE_STYLESHEET = (
    ":root{color-scheme:light dark;font-family:system-ui,-apple-system,sans-serif;}"
    "body{margin:0;padding:1rem;line-height:1.5;}"
    ".vtb-card{border:1px solid #d0d7de;border-radius:10px;padding:1rem;margin-bottom:0.75rem;}"
    ".vtb-card-header{margin-bottom:0.75rem;}"
    ".vtb-card-title{margin:0;font-size:1.1rem;font-weight:600;}"
    ".vtb-card-subtitle{margin:0.25rem 0 0;opacity:0.75;font-size:0.9rem;}"
    ".vtb-row{display:flex;flex-direction:row;flex-wrap:wrap;gap:0.75rem;}"
    ".vtb-column{display:flex;flex-direction:column;gap:0.75rem;}"
    ".vtb-metric{display:flex;flex-direction:column;padding:0.75rem;border:1px solid #d0d7de;border-radius:8px;}"
    ".vtb-metric-label{font-size:0.85rem;opacity:0.75;}"
    ".vtb-metric-value{font-size:1.4rem;font-weight:700;}"
    ".vtb-metric-delta{font-size:0.85rem;opacity:0.8;}"
    ".vtb-table{width:100%;border-collapse:collapse;margin:0.5rem 0;}"
    ".vtb-table th,.vtb-table td{border:1px solid #d0d7de;padding:0.5rem 0.75rem;text-align:left;}"
    ".vtb-form{display:flex;flex-direction:column;gap:0.75rem;}"
    ".vtb-field{display:flex;flex-direction:column;gap:0.25rem;}"
    ".vtb-btn{display:inline-block;padding:0.5rem 0.9rem;border-radius:6px;border:1px solid #0969da;"
    "background:#0969da;color:#ffffff;text-decoration:none;font-size:0.9rem;cursor:pointer;}"
    ".vtb-btn-secondary{background:transparent;color:inherit;border-color:#8c959f;}"
    ".vtb-btn-danger{background:#cf222e;border-color:#cf222e;color:#ffffff;}"
    ".vtb-btn-ghost{background:transparent;border-color:transparent;color:inherit;}"
    '.vtb-btn[disabled],.vtb-btn[aria-disabled="true"]{opacity:0.55;cursor:not-allowed;pointer-events:none;}'
    ".vtb-tabs-list{display:flex;gap:0.5rem;border-bottom:1px solid #d0d7de;margin-bottom:0.75rem;}"
    ".vtb-tab-btn{padding:0.4rem 0.75rem;border:none;background:transparent;font-weight:600;}"
    ".vtb-tab-panel{padding:0.25rem 0;}"
)


def escape_html(value: Any) -> str:
    """Escape untrusted text for safe HTML element content and quoted attribute interpolation."""
    if value is None:
        return ""
    return html.escape(str(value), quote=True)


def sanitize_url(raw: Any) -> str | None:
    r"""Allow only safe relative paths or ``http``/``https``/``mailto`` URLs.

    Neutralizes ``javascript:``, ``data:``, ``vbscript:``, protocol-relative ``//``,
    backslash-obfuscated paths such as ``/\evil.com``, and control-character obfuscated
    URLs by returning ``None``.
    """
    if not isinstance(raw, str):
        return None
    trimmed = raw.strip()
    if not trimmed:
        return None
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in trimmed):
        return None
    if "\\" in trimmed:
        return None
    if trimmed.startswith("//"):
        return None
    if trimmed.startswith(("/", "#")):
        return trimmed
    parsed = urlsplit(trimmed)
    scheme = parsed.scheme.lower()
    if scheme not in _SAFE_URL_SCHEMES:
        return None
    if scheme in ("http", "https") and not parsed.netloc:
        return None
    return trimmed


def resolve_json_pointer(pointer: str, data_model: Any) -> Any:
    """Evaluate an RFC 6901 JSON Pointer against ``data_model``, returning ``None`` if absent."""
    resolved = _resolve_pointer_raw(pointer, data_model)
    return None if resolved is _MISSING else resolved


def resolve_binding(value: Any, data_model: Mapping[str, Any]) -> Any:
    """Resolve an ``A2UIBinding`` or ``{"@path": ...}`` object against ``data_model``."""
    if isinstance(value, A2UIBinding):
        resolved = _resolve_pointer_raw(value.path, data_model)
        return "" if resolved is _MISSING else resolved
    if isinstance(value, Mapping) and len(value) == 1 and isinstance(value.get("@path"), str):
        resolved = _resolve_pointer_raw(value["@path"], data_model)
        return "" if resolved is _MISSING else resolved
    return value


def render_sep1865_html(
    surface: Surface,
    *,
    title: str | None = None,
    data_model: Mapping[str, Any] | None = None,
) -> str:
    """Render ``surface`` into a self-contained XSS-safe SEP-1865 HTML5 document."""
    effective_model: Mapping[str, Any] = data_model if data_model is not None else surface.data_model
    doc_title = escape_html(title or surface.title or surface.id)
    surface_id = escape_html(surface.id)
    catalog_id = escape_html(surface.catalog_id)

    used_ids: set[str] = set()
    _collect_ids(surface.root, used_ids)
    counter = [0]
    body_markup = _render_component(
        surface.root,
        effective_model,
        used_ids,
        counter,
        is_root=True,
    )

    return (
        "<!DOCTYPE html>"
        '<html lang="en">'
        "<head>"
        '<meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        "<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; style-src 'unsafe-inline';\">"
        f"<title>{doc_title}</title>"
        f"<style>{_BASE_STYLESHEET}</style>"
        "</head>"
        "<body>"
        f'<main data-a2ui-surface="{surface_id}" data-a2ui-catalog="{catalog_id}">'
        f"{body_markup}"
        "</main>"
        "</body>"
        "</html>"
    )


def _resolve_pointer_raw(pointer: str, data_model: Any) -> Any:
    if pointer == "":
        return data_model
    if not pointer.startswith("/"):
        return _MISSING
    current: Any = data_model
    for raw_segment in pointer[1:].split("/"):
        segment = raw_segment.replace("~1", "/").replace("~0", "~")
        if segment in _FORBIDDEN_PATH_KEYS:
            return _MISSING
        if isinstance(current, Mapping):
            if segment not in current:
                return _MISSING
            current = current[segment]
        elif isinstance(current, Sequence) and not isinstance(current, (str, bytes, bytearray)):
            if not _ARRAY_INDEX_RE.fullmatch(segment):
                return _MISSING
            idx = int(segment)
            if idx >= len(current):
                return _MISSING
            current = current[idx]
        else:
            return _MISSING
    return current


def _collect_ids(node: UIComponent, seen: set[str]) -> None:
    if node.id is not None:
        seen.add(node.id)
    if isinstance(node, (Card, Row, Column, Form)):
        for child in node.children:
            _collect_ids(child, seen)
    elif isinstance(node, Tabs):
        for tab in node.tabs:
            _collect_ids(tab.content, seen)


def _assign_id(node: UIComponent, used_ids: set[str], counter: list[int], *, is_root: bool) -> str:
    if node.id is not None:
        return node.id
    if is_root and "root" not in used_ids:
        used_ids.add("root")
        return "root"
    prefix = type(node).__name__.lower()
    while True:
        counter[0] += 1
        candidate = f"{prefix}_{counter[0]}"
        if candidate not in used_ids:
            used_ids.add(candidate)
            return candidate


def _render_component(
    node: UIComponent,
    data_model: Mapping[str, Any],
    used_ids: set[str],
    counter: list[int],
    *,
    is_root: bool = False,
) -> str:
    node_id = _assign_id(node, used_ids, counter, is_root=is_root)
    comp_name = type(node).__name__
    base_attrs = f' data-a2ui-id="{escape_html(node_id)}" data-a2ui-component="{escape_html(comp_name)}"'

    if isinstance(node, Text):
        return _render_text(node, data_model, base_attrs)
    if isinstance(node, Metric):
        return _render_metric(node, data_model, base_attrs)
    if isinstance(node, Button):
        return _render_button(node, data_model, base_attrs)
    if isinstance(node, Table):
        return _render_table(node, data_model, base_attrs)
    if isinstance(node, Card):
        return _render_card(node, data_model, used_ids, counter, base_attrs)
    if isinstance(node, Row):
        return _render_flex(node, data_model, used_ids, counter, base_attrs, css_class="vtb-row")
    if isinstance(node, Column):
        return _render_flex(node, data_model, used_ids, counter, base_attrs, css_class="vtb-column")
    if isinstance(node, Form):
        return _render_form(node, data_model, used_ids, counter, base_attrs)
    return _render_tabs(node, data_model, used_ids, counter, base_attrs)


def _render_text(node: Text, data_model: Mapping[str, Any], base_attrs: str) -> str:
    text = escape_html(resolve_binding(node.text, data_model))
    tag_map = {
        "heading": "h2",
        "subheading": "h3",
        "caption": "small",
        "code": "code",
        "body": "p",
    }
    tag = tag_map.get(node.variant, "p")
    return f"<{tag}{base_attrs}>{text}</{tag}>"


def _render_metric(node: Metric, data_model: Mapping[str, Any], base_attrs: str) -> str:
    label = escape_html(resolve_binding(node.label, data_model))
    value = escape_html(resolve_binding(node.value, data_model))
    unit_html = ""
    if node.unit is not None:
        unit_text = escape_html(resolve_binding(node.unit, data_model))
        if unit_text:
            unit_html = f' <span class="vtb-metric-unit">{unit_text}</span>'
    delta_html = ""
    if node.delta is not None:
        delta_text = escape_html(resolve_binding(node.delta, data_model))
        if delta_text:
            delta_html = f'<span class="vtb-metric-delta">{delta_text}</span>'
    return (
        f'<div{base_attrs} class="vtb-metric">'
        f'<span class="vtb-metric-label">{label}</span>'
        f'<strong class="vtb-metric-value">{value}{unit_html}</strong>'
        f"{delta_html}"
        "</div>"
    )


def _resolve_action_context(value: Any, data_model: Mapping[str, Any]) -> Any:
    if isinstance(value, A2UIBinding) or (
        isinstance(value, Mapping) and len(value) == 1 and isinstance(value.get("@path"), str)
    ):
        return resolve_binding(value, data_model)
    if isinstance(value, Mapping):
        return {str(k): _resolve_action_context(v, data_model) for k, v in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [_resolve_action_context(item, data_model) for item in value]
    return value


def _render_button(node: Button, data_model: Mapping[str, Any], base_attrs: str) -> str:
    label = escape_html(resolve_binding(node.label, data_model))
    variant_class = f"vtb-btn vtb-btn-{escape_html(node.variant)}"
    action_attr = f' data-a2ui-action="{escape_html(node.action)}"' if node.action is not None else ""
    context_attr = ""
    if node.action_context is not None:
        resolved_context = _resolve_action_context(node.action_context, data_model)
        context_attr = f' data-a2ui-action-context="{escape_html(encode_json(resolved_context))}"'
    if node.href is not None:
        resolved_href = resolve_binding(node.href, data_model)
        safe_href = sanitize_url(resolved_href)
        if safe_href is not None:
            link_disabled_attr = ' aria-disabled="true"' if node.disabled else ""
            return (
                f'<a{base_attrs} class="{variant_class}" href="{escape_html(safe_href)}" '
                f'rel="noopener noreferrer"{action_attr}{context_attr}{link_disabled_attr}>{label}</a>'
            )
    disabled_attr = ' disabled aria-disabled="true"' if node.disabled else ""
    return (
        f'<button type="button"{base_attrs} class="{variant_class}"'
        f"{action_attr}{context_attr}{disabled_attr}>{label}</button>"
    )


def _render_table(node: Table, data_model: Mapping[str, Any], base_attrs: str) -> str:
    caption_html = ""
    if node.caption is not None:
        caption_html = f"<caption>{escape_html(resolve_binding(node.caption, data_model))}</caption>"
    headers = "".join(f"<th>{escape_html(col)}</th>" for col in node.columns)
    thead = f"<thead><tr>{headers}</tr></thead>" if headers else ""

    resolved_rows = resolve_binding(node.rows, data_model)
    row_items = (
        resolved_rows
        if isinstance(resolved_rows, Sequence) and not isinstance(resolved_rows, (str, bytes, bytearray))
        else ()
    )
    body_rows: list[str] = []
    for row in row_items:
        if isinstance(row, Mapping):
            keys: Sequence[str] = node.columns or tuple(str(k) for k in row)
            cells = "".join(f"<td>{escape_html(resolve_binding(row.get(col, ''), data_model))}</td>" for col in keys)
            body_rows.append(f"<tr>{cells}</tr>")
        elif isinstance(row, Sequence) and not isinstance(row, (str, bytes, bytearray)):
            cells = "".join(f"<td>{escape_html(resolve_binding(cell, data_model))}</td>" for cell in row)
            body_rows.append(f"<tr>{cells}</tr>")
        else:
            body_rows.append(f"<tr><td>{escape_html(resolve_binding(row, data_model))}</td></tr>")
    return f'<table{base_attrs} class="vtb-table">{caption_html}{thead}<tbody>{"".join(body_rows)}</tbody></table>'


def _render_card(
    node: Card,
    data_model: Mapping[str, Any],
    used_ids: set[str],
    counter: list[int],
    base_attrs: str,
) -> str:
    header_parts: list[str] = []
    if node.title is not None:
        header_parts.append(f'<h2 class="vtb-card-title">{escape_html(resolve_binding(node.title, data_model))}</h2>')
    if node.subtitle is not None:
        header_parts.append(
            f'<p class="vtb-card-subtitle">{escape_html(resolve_binding(node.subtitle, data_model))}</p>'
        )
    header_html = f'<header class="vtb-card-header">{"".join(header_parts)}</header>' if header_parts else ""
    children_html = "".join(_render_component(child, data_model, used_ids, counter) for child in node.children)
    return f'<section{base_attrs} class="vtb-card">{header_html}{children_html}</section>'


def _render_flex(
    node: Row | Column,
    data_model: Mapping[str, Any],
    used_ids: set[str],
    counter: list[int],
    base_attrs: str,
    *,
    css_class: str,
) -> str:
    styles: list[str] = []
    if node.gap is not None and _SAFE_CSS_GAP_RE.fullmatch(node.gap.strip()):
        styles.append(f"gap:{escape_html(node.gap.strip())}")
    if node.align is not None and node.align in _ALIGN_ITEMS_MAP:
        styles.append(f"align-items:{_ALIGN_ITEMS_MAP[node.align]}")
    if isinstance(node, Row) and node.justify is not None and node.justify in _JUSTIFY_CONTENT_MAP:
        styles.append(f"justify-content:{_JUSTIFY_CONTENT_MAP[node.justify]}")
    style_attr = f' style="{";".join(styles)}"' if styles else ""
    children_html = "".join(_render_component(child, data_model, used_ids, counter) for child in node.children)
    return f'<div{base_attrs} class="{css_class}"{style_attr}>{children_html}</div>'


def _render_form(
    node: Form,
    data_model: Mapping[str, Any],
    used_ids: set[str],
    counter: list[int],
    base_attrs: str,
) -> str:
    action_attr = f' data-a2ui-action="{escape_html(node.action)}"' if node.action is not None else ""
    fields_html = "".join(_render_form_field(field, data_model) for field in node.fields)
    children_html = "".join(_render_component(child, data_model, used_ids, counter) for child in node.children)
    submit_html = ""
    if node.submit_label is not None:
        submit_text = escape_html(resolve_binding(node.submit_label, data_model))
        submit_html = f'<button type="submit" class="vtb-btn">{submit_text}</button>'
    return f'<form{base_attrs} class="vtb-form"{action_attr}>{fields_html}{children_html}{submit_html}</form>'


def _render_form_field(field: FormField, data_model: Mapping[str, Any]) -> str:
    name_attr = escape_html(field.name)
    label_text = escape_html(resolve_binding(field.label, data_model)) if field.label != "" else name_attr
    resolved_val = resolve_binding(field.value, data_model)
    val_text = escape_html(resolved_val)
    placeholder_attr = (
        f' placeholder="{escape_html(resolve_binding(field.placeholder, data_model))}"'
        if field.placeholder is not None
        else ""
    )
    required_attr = " required" if field.required else ""
    disabled_attr = " disabled" if field.disabled else ""
    min_attr = f' min="{escape_html(field.min)}"' if field.min is not None else ""
    max_attr = f' max="{escape_html(field.max)}"' if field.max is not None else ""
    pattern_attr = f' pattern="{escape_html(field.pattern)}"' if field.pattern is not None else ""
    field_id_attr = f' data-a2ui-id="{escape_html(field.id)}"' if field.id is not None else ""

    if field.field_type == "textarea":
        control = f'<textarea name="{name_attr}"{placeholder_attr}{required_attr}{disabled_attr}>{val_text}</textarea>'
    elif field.field_type == "select":
        options_html = "".join(
            f'<option value="{escape_html(opt)}"{" selected" if str(resolved_val) == opt else ""}>'
            f"{escape_html(opt)}</option>"
            for opt in field.options
        )
        control = f'<select name="{name_attr}"{required_attr}{disabled_attr}>{options_html}</select>'
    elif field.field_type == "checkbox":
        checked_attr = " checked" if bool(resolved_val) else ""
        control = f'<input type="checkbox" name="{name_attr}"{checked_attr}{required_attr}{disabled_attr}>'
    else:
        control = (
            f'<input type="{escape_html(field.field_type)}" name="{name_attr}" '
            f'value="{val_text}"{placeholder_attr}{required_attr}{disabled_attr}{min_attr}{max_attr}{pattern_attr}>'
        )
    return f'<label class="vtb-field"{field_id_attr}><span>{label_text}</span>{control}</label>'


def _render_tabs(
    node: Tabs,
    data_model: Mapping[str, Any],
    used_ids: set[str],
    counter: list[int],
    base_attrs: str,
) -> str:
    active_resolved = resolve_binding(node.active_tab, data_model)
    buttons: list[str] = []
    panels: list[str] = []
    for idx, tab in enumerate(node.tabs):
        tab_label = escape_html(resolve_binding(tab.label, data_model))
        is_active = (
            active_resolved == idx
            or (tab.id is not None and active_resolved == tab.id)
            or (idx == 0 and not isinstance(active_resolved, (int, str)))
        )
        selected_attr = "true" if is_active else "false"
        tab_id_attr = f' data-a2ui-tab-id="{escape_html(tab.id)}"' if tab.id is not None else ""
        buttons.append(
            f'<button type="button" role="tab" aria-selected="{selected_attr}" '
            f'class="vtb-tab-btn"{tab_id_attr}>{tab_label}</button>'
        )
        panel_body = _render_component(tab.content, data_model, used_ids, counter)
        hidden_attr = "" if is_active else " hidden"
        panels.append(f'<div role="tabpanel" class="vtb-tab-panel"{tab_id_attr}{hidden_attr}>{panel_body}</div>')
    return (
        f'<div{base_attrs} class="vtb-tabs">'
        f'<div role="tablist" class="vtb-tabs-list">{"".join(buttons)}</div>'
        f"{''.join(panels)}"
        "</div>"
    )
