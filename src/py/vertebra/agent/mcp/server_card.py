"""Static MCP Server Card and AI Catalog discovery documents."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from typing import Any, Final
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.mcp.models import SUPPORTED_PROTOCOL_VERSIONS, MCPHttpResponse
from vertebra.utils.serializers import encode_json_bytes

__all__ = ["MCPServerCard"]

AI_CATALOG_MEDIA_TYPE: Final = "application/ai-catalog+json"
AI_CATALOG_PATH: Final = "/.well-known/ai-catalog.json"
SERVER_CARD_MEDIA_TYPE: Final = "application/mcp-server-card+json"
SERVER_CARD_SCHEMA: Final = "https://static.modelcontextprotocol.io/schemas/v1/server-card.schema.json"

_SERVER_NAME = re.compile(r"[A-Za-z0-9.-]+/[A-Za-z0-9._-]+")
_VERSION_RANGE = re.compile(r"^[~^=<>]|[\s,*|]|(?:^|\.)[xX](?:\.|$)")
_CATALOG_IDENTIFIER = re.compile(r"urn:air:[A-Za-z0-9.-]+:mcp:[A-Za-z0-9._-]+")
_DISCOVERY_CORS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
    "Access-Control-Allow-Headers": "If-None-Match, Accept",
    "Access-Control-Expose-Headers": "ETag",
}


class MCPServerCard(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Explicit public identity and Streamable HTTP URL of an MCP server."""

    name: str
    version: str
    description: str
    public_url: str
    title: str | None = None
    website_url: str | None = None
    catalog_identifier: str | None = None
    max_age: int = 300

    def __post_init__(self) -> None:
        """Validate the Server Card record before publishing it."""
        if len(self.name) > 200 or _SERVER_NAME.fullmatch(self.name) is None:
            raise ValueError("MCP Server Card name must use reverse DNS and a server name")
        if not self.version.strip() or len(self.version) > 255:
            raise ValueError("MCP Server Card version must contain 1–255 characters")
        if _VERSION_RANGE.search(self.version):
            raise ValueError("MCP Server Card version must be a single version")
        if not self.description.strip() or len(self.description) > 100:
            raise ValueError("MCP Server Card description must contain 1–100 characters")
        if self.title is not None and not 1 <= len(self.title) <= 100:
            raise ValueError("MCP Server Card title must contain 1–100 characters")
        _validate_public_url(self.public_url)
        if self.website_url is not None:
            _validate_public_url(self.website_url)
        if self.catalog_identifier is not None and _CATALOG_IDENTIFIER.fullmatch(self.catalog_identifier) is None:
            raise ValueError("MCP AI Catalog identifier must use urn:air:<publisher>:mcp:<name>")
        if type(self.max_age) is not int or not 0 <= self.max_age <= 2_147_483_647:
            raise ValueError("MCP discovery max_age must be a valid HTTP delta-seconds value")

    def document(self) -> dict[str, Any]:
        """Return the pinned Server Card schema projection."""
        document: dict[str, Any] = {
            "$schema": SERVER_CARD_SCHEMA,
            "name": self.name,
            "version": self.version,
            "description": self.description,
            "remotes": [
                {
                    "type": "streamable-http",
                    "url": self.public_url,
                    "supportedProtocolVersions": list(SUPPORTED_PROTOCOL_VERSIONS),
                }
            ],
        }
        if self.title is not None:
            document["title"] = self.title
        if self.website_url is not None:
            document["websiteUrl"] = self.website_url
        return document

    def catalog(self) -> dict[str, Any] | None:
        """Return the AI Catalog when a public catalog identifier is configured."""
        if self.catalog_identifier is None:
            return None
        return {
            "specVersion": "1.0",
            "entries": [
                {
                    "identifier": self.catalog_identifier,
                    "type": SERVER_CARD_MEDIA_TYPE,
                    "url": self.public_url.rstrip("/") + "/server-card",
                },
            ],
        }


class _DiscoveryDocument:
    """Immutable serialized representation shared by metadata routes."""

    def __init__(self, document: Mapping[str, Any], media_type: str, max_age: int) -> None:
        self._body = encode_json_bytes(document)
        self._headers = {
            **_DISCOVERY_CORS,
            "Content-Type": media_type,
            "Cache-Control": f"public, max-age={max_age}",
            "ETag": '"' + hashlib.sha256(self._body).hexdigest() + '"',
        }

    def response(self, method: str, if_none_match: str = "") -> MCPHttpResponse:
        """Serve a cached representation with weak ETag comparison for GET and HEAD."""
        if method == "OPTIONS":
            return MCPHttpResponse(status=204, headers={**_DISCOVERY_CORS, "Allow": "GET, HEAD, OPTIONS"})
        matches = any(
            value.strip().removeprefix("W/") in {"*", self._headers["ETag"]} for value in if_none_match.split(",")
        )
        return MCPHttpResponse(
            status=304 if matches else 200,
            headers=dict(self._headers),
            body=b"" if matches or method == "HEAD" else self._body,
        )


def _validate_public_url(value: str) -> None:
    parsed = urlsplit(value)
    if (
        any(ord(char) <= 32 or char in {'"', "\\"} for char in value)
        or parsed.scheme not in {"https", "http"}
        or not parsed.hostname
        or parsed.username is not None
        or "?" in value
        or "#" in value
    ):
        raise ValueError("MCP Server Card URLs must be absolute HTTP URLs without credentials, query, or fragment")
    if parsed.port is not None and parsed.port == 0:
        raise ValueError("MCP Server Card URLs must use a valid port")
