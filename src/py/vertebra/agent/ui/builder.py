"""Native ``msgspec.Struct`` dual Surface builder for A2UI v1.0 and SEP-1865 HTML fallback.

Defines immutable declarative UI primitives (``Surface``, ``Card``, ``Row``, ``Column``,
``Text``, ``Metric``, ``Table``, ``Form``, ``Button``, ``Tabs``) with zero Pydantic
dependencies, strict Unicode UAX #31 component identifier validation, A2UI v1.0 wire
message projection, and self-contained SEP-1865 HTML fallback rendering.
"""

import re
from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import msgspec

from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json, encode_json_bytes

A2UI_PROTOCOL_VERSION: str = "1.0"
A2UI_URI_PREFIX: str = "a2ui://"
A2UI_DEFAULT_CATALOG_ID: str = "https://a2ui.org/catalogs/standard/v1.0"

__all__ = (
    "A2UIBinding",
    "BindableText",
    "BindableValue",
    "Button",
    "Card",
    "Column",
    "Form",
    "FormField",
    "Metric",
    "Row",
    "Surface",
    "SurfaceTemplate",
    "TabItem",
    "Table",
    "Tabs",
    "Text",
    "UIComponent",
    "path_ref",
    "validate_component_id",
)

_NON_IDENT_RUN_RE = re.compile(r"[^0-9A-Za-z_]+")
_VALID_VISIBILITY = frozenset({"model", "app"})


def validate_component_id(component_id: str, *, field_name: str = "id") -> str:
    """Validate that ``component_id`` conforms to Unicode UAX #31 identifier syntax.

    Rejects empty strings, hyphens (for example ``row-label``), whitespace, punctuation,
    and leading digits.
    """
    if not component_id or not component_id.isidentifier():
        msg = (
            f"Invalid A2UI {field_name} {component_id!r}: "
            "must be a valid UAX #31 identifier without hyphens, whitespace, or leading digits"
        )
        raise ValueError(msg)
    return component_id


class A2UIBinding(msgspec.Struct, frozen=True, gc=False):
    """RFC 6901 JSON Pointer data-model binding serialized as ``{"@path": "..."}``."""

    path: str
    """RFC 6901 JSON Pointer targeting the surface data model (``""`` or ``"/..."``)."""

    def __post_init__(self) -> None:
        """Validate RFC 6901 JSON Pointer prefix syntax."""
        if self.path != "" and not self.path.startswith("/"):
            msg = f"A2UIBinding path must be '' or start with '/': {self.path!r}"
            raise ValueError(msg)

    def to_wire(self) -> dict[str, str]:
        """Serialize this binding into an A2UI v1.0 ``@path`` object."""
        return {"@path": self.path}


def path_ref(path: str) -> A2UIBinding:
    """Create an A2UI v1.0 ``{"@path": ...}`` RFC 6901 JSON Pointer binding."""
    return A2UIBinding(path=path)


type BindableText = str | A2UIBinding
type BindableValue = str | int | float | bool | A2UIBinding | None


class Text(msgspec.Struct, frozen=True, gc=False):
    """Declarative text display component."""

    text: BindableText
    """Text content or RFC 6901 ``A2UIBinding`` reference."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    variant: Literal["body", "heading", "subheading", "caption", "code"] = "body"
    """Typographic presentation variant."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate explicit component identifier."""
        if self.id is not None:
            validate_component_id(self.id)


class Metric(msgspec.Struct, frozen=True, gc=False):
    """Declarative KPI metric readout component."""

    label: BindableText
    """Metric label or data-model binding."""
    value: BindableValue
    """Primary metric value or data-model binding."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    unit: BindableText | None = None
    """Optional unit suffix (for example ``"ms"`` or ``"USD"``)."""
    delta: BindableText | None = None
    """Optional change indicator (for example ``"+4.2%"``)."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate explicit component identifier."""
        if self.id is not None:
            validate_component_id(self.id)


class Button(msgspec.Struct, frozen=True):
    """Interactive action button or safe link component."""

    label: BindableText
    """Button caption or data-model binding."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    action: str | None = None
    """A2UI action identifier emitted when activated."""
    action_context: Mapping[str, Any] | None = None
    """Optional key-value context (including ``A2UIBinding`` values) sent with ``action``."""
    variant: Literal["primary", "secondary", "danger", "ghost"] = "primary"
    """Visual emphasis variant."""
    href: BindableText | None = None
    """Optional navigation URL (sanitized against unsafe schemes in HTML fallback)."""
    disabled: bool = False
    """Whether user interaction is disabled."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate explicit component identifier and detach action context mapping."""
        if self.id is not None:
            validate_component_id(self.id)
        if self.action_context is not None:
            msgspec.structs.force_setattr(self, "action_context", dict(self.action_context))


class Table(msgspec.Struct, frozen=True):
    """Structured tabular data display component."""

    columns: Sequence[str] = ()
    """Ordered column headers."""
    rows: Sequence[Sequence[Any] | Mapping[str, Any]] | A2UIBinding = ()
    """Static row sequences/mappings or an ``A2UIBinding`` pointing to a row array."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    caption: BindableText | None = None
    """Optional table caption."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate component identifier and normalize columns and rows to immutable tuples."""
        if self.id is not None:
            validate_component_id(self.id)
        if isinstance(self.columns, (str, bytes)):
            msg = "Table.columns must be a sequence of column header strings"
            raise TypeError(msg)
        msgspec.structs.force_setattr(self, "columns", tuple(str(col) for col in self.columns))
        if not isinstance(self.rows, A2UIBinding):
            if isinstance(self.rows, (str, bytes)):
                msg = "Table.rows must be a sequence of rows or an A2UIBinding"
                raise TypeError(msg)
            frozen_rows: list[Any] = []
            for row in self.rows:
                if isinstance(row, Mapping):
                    frozen_rows.append(dict(row))
                elif not isinstance(row, (str, bytes)):
                    frozen_rows.append(tuple(row))
                else:
                    frozen_rows.append(row)
            msgspec.structs.force_setattr(self, "rows", tuple(frozen_rows))


class FormField(msgspec.Struct, frozen=True):
    """Declarative input field descriptor nested inside ``Form``."""

    name: str
    """Form field submission name."""
    label: BindableText = ""
    """Visible field label."""
    field_type: Literal["text", "email", "number", "password", "textarea", "checkbox", "select"] = "text"
    """HTML/A2UI input control kind."""
    value: BindableValue = None
    """Initial value or RFC 6901 ``A2UIBinding`` reference."""
    placeholder: BindableText | None = None
    """Optional placeholder hint."""
    required: bool = False
    """Whether the field must be populated before submission."""
    options: Sequence[str] = ()
    """Choice options when ``field_type == "select"``."""
    id: str | None = None
    """Optional explicit UAX #31 identifier."""
    disabled: bool = False
    """Whether user interaction with the field is disabled."""
    min: int | float | str | None = None
    """Optional minimum value or date/number constraint."""
    max: int | float | str | None = None
    """Optional maximum value or date/number constraint."""
    pattern: str | None = None
    """Optional regular-expression validation pattern."""

    def __post_init__(self) -> None:
        """Validate field name, optional ID, and immutable options tuple."""
        if not self.name.strip():
            msg = "FormField.name must be a non-empty string"
            raise ValueError(msg)
        if self.id is not None:
            validate_component_id(self.id)
        if isinstance(self.options, (str, bytes)):
            msg = "FormField.options must be a sequence of option strings"
            raise TypeError(msg)
        msgspec.structs.force_setattr(self, "options", tuple(str(opt) for opt in self.options))


class Form(msgspec.Struct, frozen=True):
    """Interactive form container dispatching an A2UI action on submission."""

    children: "Sequence[UIComponent]" = ()
    """Nested child components rendered inside the form."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    action: str | None = None
    """A2UI action identifier emitted on form submission."""
    action_context: Mapping[str, Any] | None = None
    """Optional static or bound key-value context sent with the form action."""
    submit_label: BindableText | None = None
    """Optional submit button label rendered when provided."""
    fields: Sequence[FormField] = ()
    """Declarative ``FormField`` input controls."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate component identifier and freeze children, fields, and action context."""
        if self.id is not None:
            validate_component_id(self.id)
        msgspec.structs.force_setattr(self, "children", tuple(self.children))
        msgspec.structs.force_setattr(self, "fields", tuple(self.fields))
        if self.action_context is not None:
            msgspec.structs.force_setattr(self, "action_context", dict(self.action_context))


class TabItem(msgspec.Struct, frozen=True):
    """Single tab panel entry inside a ``Tabs`` container."""

    label: BindableText
    """Tab header label or data-model binding."""
    content: "UIComponent"
    """Root component rendered inside this tab panel."""
    id: str | None = None
    """Optional explicit UAX #31 identifier for this tab entry."""

    def __post_init__(self) -> None:
        """Validate optional tab identifier."""
        if self.id is not None:
            validate_component_id(self.id)


class Tabs(msgspec.Struct, frozen=True):
    """Tabbed multi-panel container component."""

    tabs: Sequence[TabItem] = ()
    """Ordered sequence of ``TabItem`` panels."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    active_tab: int | str | A2UIBinding = 0
    """Initially selected tab index, tab ID, or data-model binding."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate component identifier and freeze tab items."""
        if self.id is not None:
            validate_component_id(self.id)
        msgspec.structs.force_setattr(self, "tabs", tuple(self.tabs))


class Card(msgspec.Struct, frozen=True):
    """Titled container card grouping related UI components."""

    children: "Sequence[UIComponent]" = ()
    """Nested child components rendered inside the card body."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    title: BindableText | None = None
    """Optional card header title or data-model binding."""
    subtitle: BindableText | None = None
    """Optional secondary card header subtitle or data-model binding."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate component identifier and freeze child components."""
        if self.id is not None:
            validate_component_id(self.id)
        msgspec.structs.force_setattr(self, "children", tuple(self.children))


class Row(msgspec.Struct, frozen=True):
    """Horizontal flex layout container."""

    children: "Sequence[UIComponent]" = ()
    """Child components laid out horizontally."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    gap: str | None = None
    """Optional CSS spacing token between children."""
    align: Literal["start", "center", "end", "stretch"] | None = None
    """Cross-axis alignment."""
    justify: Literal["start", "center", "end", "between", "around"] | None = None
    """Main-axis justification."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate component identifier and freeze child components."""
        if self.id is not None:
            validate_component_id(self.id)
        msgspec.structs.force_setattr(self, "children", tuple(self.children))


class Column(msgspec.Struct, frozen=True):
    """Vertical flex layout container."""

    children: "Sequence[UIComponent]" = ()
    """Child components stacked vertically."""
    id: str | None = None
    """Optional explicit UAX #31 component identifier."""
    gap: str | None = None
    """Optional CSS spacing token between children."""
    align: Literal["start", "center", "end", "stretch"] | None = None
    """Cross-axis alignment."""
    catalog_id: str | None = None
    """Optional component-level A2UI catalog override."""

    def __post_init__(self) -> None:
        """Validate component identifier and freeze child components."""
        if self.id is not None:
            validate_component_id(self.id)
        msgspec.structs.force_setattr(self, "children", tuple(self.children))


type UIComponent = Card | Row | Column | Text | Metric | Table | Form | Button | Tabs


class Surface(msgspec.Struct, frozen=True):
    """Declarative UI surface projecting to both A2UI v1.0 JSON and SEP-1865 HTML fallback."""

    id: str
    """UAX #31 surface identifier serialized as ``surfaceId``."""
    root: UIComponent
    """Root component tree of this surface."""
    catalog_id: str = A2UI_DEFAULT_CATALOG_ID
    """A2UI component catalog URI."""
    data_model: Mapping[str, Any] = msgspec.field(default_factory=dict)
    """Initial key-value data model bound by ``{"@path": ...}`` expressions."""
    send_data_model: bool = False
    """Request A2UI clients to send ``rendererDataModel`` back on tool invocations."""
    theme: Mapping[str, Any] | None = None
    """Optional theme dictionary attached to ``createSurface``."""
    title: str | None = None
    """Optional document and MCP resource display title."""
    description: str = ""
    """Optional human-readable resource description."""

    def __post_init__(self) -> None:
        """Validate surface ID, catalog ID, and component tree uniqueness."""
        validate_component_id(self.id, field_name="surface id")
        if not self.catalog_id.strip():
            msg = "Surface.catalog_id must be a non-empty string"
            raise ValueError(msg)
        msgspec.structs.force_setattr(self, "data_model", dict(self.data_model))
        if self.theme is not None:
            msgspec.structs.force_setattr(self, "theme", dict(self.theme))
        _flatten_tree(self.root)

    @classmethod
    def template(
        cls,
        uri: str,
        root: "UIComponent | Surface",
        *,
        surface_id: str | None = None,
        catalog_id: str | None = None,
        data_model: Mapping[str, Any] | None = None,
        send_data_model: bool | None = None,
        theme: Mapping[str, Any] | None = None,
        title: str | None = None,
        description: str = "",
        fallback_uri: str | None = None,
        visibility: Sequence[str] | None = None,
    ) -> "SurfaceTemplate":
        """Bind a declarative ``Surface`` to an ``a2ui://`` URI and derived ``ui://`` fallback URI."""
        if not uri.startswith(A2UI_URI_PREFIX) or uri == A2UI_URI_PREFIX:
            msg = f"Surface.template uri must start with {A2UI_URI_PREFIX!r} and include a path: {uri!r}"
            raise ValueError(msg)

        if isinstance(root, Surface):
            surface = root
            if (
                surface_id is not None
                or catalog_id is not None
                or data_model is not None
                or send_data_model is not None
                or theme is not None
                or title is not None
                or description
            ):
                surface = msgspec.structs.replace(
                    root,
                    id=surface_id if surface_id is not None else root.id,
                    catalog_id=catalog_id if catalog_id is not None else root.catalog_id,
                    data_model=dict(data_model) if data_model is not None else dict(root.data_model),
                    send_data_model=send_data_model if send_data_model is not None else root.send_data_model,
                    theme=dict(theme) if theme is not None else root.theme,
                    title=title if title is not None else root.title,
                    description=description or root.description,
                )
        else:
            resolved_id = surface_id if surface_id is not None else _derive_surface_id(uri)
            surface = cls(
                id=resolved_id,
                root=root,
                catalog_id=catalog_id if catalog_id is not None else A2UI_DEFAULT_CATALOG_ID,
                data_model=dict(data_model) if data_model is not None else {},
                send_data_model=send_data_model if send_data_model is not None else False,
                theme=dict(theme) if theme is not None else None,
                title=title,
                description=description,
            )

        resolved_fallback = fallback_uri if fallback_uri is not None else f"ui://{uri.removeprefix(A2UI_URI_PREFIX)}"
        return SurfaceTemplate(
            uri=uri,
            fallback_uri=resolved_fallback,
            surface=surface,
            visibility=tuple(visibility) if visibility is not None else None,
        )

    def to_a2ui_messages(self, *, include_data_model: bool = True) -> list[dict[str, Any]]:
        """Project this surface into canonical A2UI v1.0 JSON message envelopes."""
        root_id, components = _flatten_tree(self.root)
        create_payload: dict[str, Any] = {
            "surfaceId": self.id,
            "catalogId": self.catalog_id,
            "rootId": root_id,
        }
        if self.send_data_model:
            create_payload["sendDataModel"] = True
        if self.theme is not None:
            create_payload["theme"] = _to_wire_value(self.theme)

        messages: list[dict[str, Any]] = [
            {"version": A2UI_PROTOCOL_VERSION, "createSurface": create_payload},
            {
                "version": A2UI_PROTOCOL_VERSION,
                "updateComponents": {
                    "surfaceId": self.id,
                    "rootId": root_id,
                    "components": components,
                },
            },
        ]
        if include_data_model and self.data_model:
            messages.append(self.update_data_model_message(path="", value=dict(self.data_model)))
        return messages

    def to_a2ui_json(self, *, include_data_model: bool = True) -> str:
        """Serialize this surface to a UTF-8 A2UI v1.0 JSON string via ``vertebra.utils.serializers``."""
        return encode_json(self.to_a2ui_messages(include_data_model=include_data_model))

    def to_a2ui_bytes(self, *, include_data_model: bool = True) -> bytes:
        """Serialize this surface to A2UI v1.0 JSON bytes via ``vertebra.utils.serializers``."""
        return encode_json_bytes(self.to_a2ui_messages(include_data_model=include_data_model))

    def update_data_model_message(
        self,
        path: str = "",
        value: Any = None,
        *,
        op: Literal["replace", "merge"] = "replace",
    ) -> dict[str, Any]:
        """Build an A2UI v1.0 ``updateDataModel`` message envelope targeting this surface."""
        if path != "" and not path.startswith("/"):
            msg = f"updateDataModel path must be '' or start with '/': {path!r}"
            raise ValueError(msg)
        payload: dict[str, Any] = {
            "surfaceId": self.id,
            "path": path,
            "value": _to_wire_value(value),
        }
        if op != "replace":
            payload["op"] = op
        return {"version": A2UI_PROTOCOL_VERSION, "updateDataModel": payload}

    def delete_surface_message(self) -> dict[str, Any]:
        """Build an A2UI v1.0 ``deleteSurface`` message envelope for this surface."""
        return {"version": A2UI_PROTOCOL_VERSION, "deleteSurface": {"surfaceId": self.id}}

    def to_sep1865_html(
        self,
        *,
        title: str | None = None,
        data_model: Mapping[str, Any] | None = None,
    ) -> str:
        """Render a self-contained XSS-safe SEP-1865 ``ui://`` HTML5 fallback document."""
        fallback_mod = ensure_module("vertebra.agent.ui.html_fallback")
        return cast("str", fallback_mod.render_sep1865_html(self, title=title, data_model=data_model))


class SurfaceTemplate(msgspec.Struct, frozen=True):
    """Dual-protocol UI resource template binding an ``a2ui://`` URI and ``ui://`` fallback."""

    uri: str
    """Primary A2UI resource URI starting with ``a2ui://``."""
    fallback_uri: str
    """SEP-1865 HTML fallback resource URI starting with ``ui://``."""
    surface: Surface
    """Underlying declarative ``Surface`` definition."""
    visibility: tuple[str, ...] | None = None
    """Optional MCP Apps / A2UI visibility constraint (``("model",)``, ``("app",)``, or both)."""

    def __post_init__(self) -> None:
        """Validate ``a2ui://`` and ``ui://`` URI prefixes and visibility entries."""
        if not self.uri.startswith(A2UI_URI_PREFIX) or self.uri == A2UI_URI_PREFIX:
            msg = f"SurfaceTemplate.uri must start with {A2UI_URI_PREFIX!r}: {self.uri!r}"
            raise ValueError(msg)
        if not self.fallback_uri.startswith("ui://") or self.fallback_uri == "ui://":
            msg = f"SurfaceTemplate.fallback_uri must start with 'ui://': {self.fallback_uri!r}"
            raise ValueError(msg)
        if self.visibility is not None:
            cleaned: list[str] = []
            for entry in self.visibility:
                if entry not in _VALID_VISIBILITY:
                    msg = f"Invalid SurfaceTemplate visibility value {entry!r}; expected 'model' and/or 'app'"
                    raise ValueError(msg)
                if entry not in cleaned:
                    cleaned.append(entry)
            msgspec.structs.force_setattr(self, "visibility", tuple(cleaned))

    def to_a2ui_messages(self, *, include_data_model: bool = True) -> list[dict[str, Any]]:
        """Project the template's surface into canonical A2UI v1.0 JSON message envelopes."""
        return self.surface.to_a2ui_messages(include_data_model=include_data_model)

    def to_a2ui_json(self, *, include_data_model: bool = True) -> str:
        """Serialize the template's surface to A2UI v1.0 JSON text."""
        return self.surface.to_a2ui_json(include_data_model=include_data_model)

    def to_sep1865_html(
        self,
        *,
        title: str | None = None,
        data_model: Mapping[str, Any] | None = None,
    ) -> str:
        """Render the template's surface to a self-contained XSS-safe SEP-1865 HTML document."""
        return self.surface.to_sep1865_html(title=title, data_model=data_model)


def _derive_surface_id(uri: str) -> str:
    raw = uri.removeprefix(A2UI_URI_PREFIX).strip("/")
    normalized = _NON_IDENT_RUN_RE.sub("_", raw).strip("_")
    if not normalized:
        return "surface"
    if normalized[0].isdigit():
        normalized = f"s_{normalized}"
    return validate_component_id(normalized, field_name="surface id")


def _to_wire_value(value: Any) -> Any:
    if isinstance(value, A2UIBinding):
        return value.to_wire()
    if isinstance(value, Mapping):
        return {str(k): _to_wire_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_wire_value(item) for item in value]
    return value


def _serialize_leaf_fields(node: Text | Metric | Button | Table, wire: dict[str, Any]) -> None:
    if isinstance(node, Text):
        wire["text"] = _to_wire_value(node.text)
        if node.variant != "body":
            wire["variant"] = node.variant
    elif isinstance(node, Metric):
        wire["label"] = _to_wire_value(node.label)
        wire["value"] = _to_wire_value(node.value)
        if node.unit is not None:
            wire["unit"] = _to_wire_value(node.unit)
        if node.delta is not None:
            wire["delta"] = _to_wire_value(node.delta)
    elif isinstance(node, Button):
        wire["label"] = _to_wire_value(node.label)
        if node.action is not None:
            action_obj: dict[str, Any] = {"name": node.action}
            if node.action_context is not None:
                action_obj["context"] = _to_wire_value(node.action_context)
            wire["action"] = action_obj
        if node.variant != "primary":
            wire["variant"] = node.variant
        if node.href is not None:
            wire["href"] = _to_wire_value(node.href)
        if node.disabled:
            wire["disabled"] = True
    else:
        wire["columns"] = list(node.columns)
        wire["rows"] = _to_wire_value(node.rows)
        if node.caption is not None:
            wire["caption"] = _to_wire_value(node.caption)


def _serialize_container_fields(
    node: Card | Row | Column | Form | Tabs,
    wire: dict[str, Any],
    visit: Any,
) -> None:
    if isinstance(node, Card):
        if node.title is not None:
            wire["title"] = _to_wire_value(node.title)
        if node.subtitle is not None:
            wire["subtitle"] = _to_wire_value(node.subtitle)
        child_ids = [visit(child) for child in node.children]
        if child_ids:
            wire["children"] = child_ids
    elif isinstance(node, Row):
        if node.gap is not None:
            wire["gap"] = node.gap
        if node.align is not None:
            wire["align"] = node.align
        if node.justify is not None:
            wire["justify"] = node.justify
        child_ids = [visit(child) for child in node.children]
        if child_ids:
            wire["children"] = child_ids
    elif isinstance(node, Column):
        if node.gap is not None:
            wire["gap"] = node.gap
        if node.align is not None:
            wire["align"] = node.align
        child_ids = [visit(child) for child in node.children]
        if child_ids:
            wire["children"] = child_ids
    elif isinstance(node, Form):
        if node.action is not None:
            form_action: dict[str, Any] = {"name": node.action}
            if node.action_context is not None:
                form_action["context"] = _to_wire_value(node.action_context)
            wire["action"] = form_action
        if node.submit_label is not None:
            wire["submitLabel"] = _to_wire_value(node.submit_label)
        if node.fields:
            wire["fields"] = [_serialize_form_field(field) for field in node.fields]
        child_ids = [visit(child) for child in node.children]
        if child_ids:
            wire["children"] = child_ids
    else:
        tab_items: list[dict[str, Any]] = []
        child_ids = []
        for tab in node.tabs:
            child_id = visit(tab.content)
            child_ids.append(child_id)
            entry: dict[str, Any] = {
                "title": _to_wire_value(tab.label),
                "child": child_id,
            }
            if tab.id is not None:
                entry["id"] = tab.id
            tab_items.append(entry)
        wire["tabItems"] = tab_items
        if child_ids:
            wire["children"] = child_ids
        wire["activeTab"] = _to_wire_value(node.active_tab)


def _flatten_tree(root: UIComponent) -> tuple[str, list[dict[str, Any]]]:
    explicit_ids: set[str] = set()
    _collect_explicit_ids(root, explicit_ids)

    used_ids: set[str] = set(explicit_ids)
    emitted: list[dict[str, Any]] = []
    counter = [0]

    def _next_id(prefix: str, *, is_root: bool = False) -> str:
        if is_root and "root" not in used_ids:
            used_ids.add("root")
            return "root"
        while True:
            counter[0] += 1
            candidate = f"{prefix}_{counter[0]}"
            if candidate not in used_ids:
                used_ids.add(candidate)
                return candidate

    def _visit(node: UIComponent, *, is_root: bool = False) -> str:
        comp_name = type(node).__name__
        node_id = node.id if node.id is not None else _next_id(comp_name.lower(), is_root=is_root)
        validate_component_id(node_id)

        wire: dict[str, Any] = {"id": node_id, "component": comp_name}
        if node.catalog_id is not None:
            wire["@catalogId"] = node.catalog_id
        emitted.append(wire)

        if isinstance(node, (Text, Metric, Button, Table)):
            _serialize_leaf_fields(node, wire)
        else:
            _serialize_container_fields(node, wire, _visit)
        return node_id

    root_id = _visit(root, is_root=True)
    return root_id, emitted


def _serialize_form_field(field: FormField) -> dict[str, Any]:
    out: dict[str, Any] = {
        "name": field.name,
        "type": field.field_type,
    }
    if field.id is not None:
        out["id"] = field.id
    if field.label != "":
        out["label"] = _to_wire_value(field.label)
    if field.value is not None:
        out["value"] = _to_wire_value(field.value)
    if field.placeholder is not None:
        out["placeholder"] = _to_wire_value(field.placeholder)
    if field.required:
        out["required"] = True
    if field.disabled:
        out["disabled"] = True
    if field.min is not None:
        out["min"] = field.min
    if field.max is not None:
        out["max"] = field.max
    if field.pattern is not None:
        out["pattern"] = field.pattern
    if field.options:
        out["options"] = list(field.options)
    return out


def _collect_explicit_ids(node: UIComponent, seen: set[str]) -> None:
    if node.id is not None:
        validate_component_id(node.id)
        if node.id in seen:
            msg = f"Duplicate A2UI component id: {node.id!r}"
            raise ValueError(msg)
        seen.add(node.id)
    if isinstance(node, (Card, Row, Column, Form)):
        for child in node.children:
            _collect_explicit_ids(child, seen)
    elif isinstance(node, Tabs):
        for tab in node.tabs:
            _collect_explicit_ids(tab.content, seen)
