"""Tests for JSON Schema to TypeNode conversion constraints, recursion, and intersections."""

from typing import Any

import pytest

from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
)
from vertebra.build.codegen._json_schema import json_schema_to_type_node


def test_closed_recursive_schema_with_defaults_escaped_pointers_and_bounds() -> None:
    """Closed recursive JSON Schema preserves defaults, bounds, escaped pointers, and scalar defs."""
    schema: dict[str, Any] = {
        "title": "RecursiveItem",
        "type": "object",
        "additionalProperties": False,
        "required": ["price", "tags"],
        "$defs": {
            "a/b~c": {
                "type": "string",
                "minLength": 2,
                "maxLength": 16,
                "pattern": r"^[a-z]+$",
            },
            "Node": {
                "type": "object",
                "additionalProperties": False,
                "required": ["id"],
                "properties": {
                    "id": {"type": "integer", "minimum": 1, "exclusiveMaximum": 100},
                    "enabled": {"type": "boolean", "default": False},
                    "count": {"type": "integer", "default": 0},
                    "label": {"type": "string", "default": ""},
                    "next": {"$ref": "#/$defs/Node"},
                },
            },
        },
        "properties": {
            "price": {"type": "string", "format": "decimal"},
            "slug": {"$ref": "#/$defs/a~1b~0c"},
            "node": {"$ref": "#/$defs/Node"},
            "tags": {
                "type": "array",
                "minItems": 1,
                "maxItems": 5,
                "uniqueItems": True,
                "items": {"type": "string"},
            },
        },
    }

    node = json_schema_to_type_node(schema)
    assert isinstance(node, ObjectType)
    assert node.closed is True
    assert node.optional_fields == {"slug", "node"}
    assert node.fields["price"] == PrimitiveType("string", format="decimal")

    slug_node = node.fields["slug"]
    assert isinstance(slug_node, AnnotatedType)
    assert slug_node.base == PrimitiveType("string")
    assert ("min_length", 2) in slug_node.metadata
    assert ("max_length", 16) in slug_node.metadata
    assert ("pattern", r"^[a-z]+$") in slug_node.metadata

    tags_node = node.fields["tags"]
    assert isinstance(tags_node, AnnotatedType)
    assert isinstance(tags_node.base, ArrayType)
    assert ("min_items", 1) in tags_node.metadata
    assert ("max_items", 5) in tags_node.metadata
    assert ("unique_items", True) in tags_node.metadata

    inner_node = node.fields["node"]
    assert isinstance(inner_node, ObjectType)
    assert inner_node.closed is True
    assert inner_node.defaults == {"enabled": False, "count": 0, "label": ""}
    assert inner_node.fields["next"] == NamedTypeRef("Node")
    id_node = inner_node.fields["id"]
    assert isinstance(id_node, AnnotatedType)
    assert ("ge", 1) in id_node.metadata
    assert ("lt", 100) in id_node.metadata


def test_allof_merges_compatible_objects_and_rejects_conflicts() -> None:
    """Compatible allOf object branches merge fields and required sets; conflicting properties fail."""
    merged = json_schema_to_type_node(
        {
            "title": "Combined",
            "allOf": [
                {
                    "type": "object",
                    "required": ["id"],
                    "properties": {"id": {"type": "integer"}, "note": {"type": "string"}},
                },
                {
                    "type": "object",
                    "required": ["note"],
                    "properties": {"note": {"type": "string"}, "active": {"type": "boolean", "default": False}},
                },
            ],
        }
    )
    assert isinstance(merged, ObjectType)
    assert merged.name == "Combined"
    assert set(merged.fields) == {"id", "note", "active"}
    assert merged.optional_fields == {"active"}
    assert merged.defaults == {"active": False}

    with pytest.raises(ValueError, match="Incompatible allOf"):
        json_schema_to_type_node(
            {
                "allOf": [
                    {"type": "object", "properties": {"id": {"type": "integer"}}},
                    {"type": "object", "properties": {"id": {"type": "string"}}},
                ]
            }
        )


@pytest.mark.parametrize(
    "bad_schema",
    [
        {"$ref": "#/$defs/Missing"},
        {"$ref": "https://example.com/schema.json"},
        {"type": "object", "if": {"properties": {"a": {"const": 1}}}, "then": {"required": ["b"]}},
        {"not": {"type": "string"}},
        {"type": "object", "dependentRequired": {"a": ["b"]}},
    ],
)
def test_json_schema_rejects_missing_external_refs_and_conditionals(bad_schema: dict[str, Any]) -> None:
    """Missing refs, external refs, and conditional validation keywords raise ValueError."""
    with pytest.raises(ValueError):
        json_schema_to_type_node(bad_schema)
