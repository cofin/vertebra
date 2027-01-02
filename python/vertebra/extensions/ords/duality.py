"""Oracle 26ai JSON Relational Duality View canonical ORDS CRUD handler."""

import urllib.parse
from collections.abc import Mapping
from typing import Any

import msgspec

from vertebra.extensions.ords.http import (
    ORDSAuthProvider,
    ORDSTransportProtocol,
    encode_path_segment,
    encode_qbe_param,
    merge_headers_ci,
    resolve_transport,
    send_with_auth_retry,
    validate_header_value,
    validate_headers_mapping,
)
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.utils.http_client import AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "DualityViewMCPHandler",
    "DualityViewSpec",
)


class DualityViewSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Metadata for an Oracle 26ai JSON Relational Duality View exposed over ORDS."""

    view_name: str
    root_table: str
    schema_name: str | None = None
    etag_checked: bool = True
    json_schema: dict[str, Any] = msgspec.field(default_factory=dict)


class DualityViewMCPHandler:
    """Handles canonical ``/ords/<schema>/<view>/`` CRUD over Oracle 26ai JSON Relational Duality Views."""

    __slots__ = ("_owned_transport", "auth_provider", "base_url", "default_headers", "spec", "transport")

    def __init__(
        self,
        base_url: str,
        spec: DualityViewSpec,
        transport: ORDSTransportProtocol | None = None,
        *,
        http_client: AsyncHttpRequester | None = None,
        auth_provider: ORDSAuthProvider | None = None,
        default_headers: Mapping[str, str] | None = None,
    ) -> None:
        """Initialize a Duality View CRUD handler with canonical ORDS path resolution and auth."""
        self.base_url = base_url.rstrip("/")
        self.spec = spec
        self.transport, self._owned_transport = resolve_transport(transport, http_client)
        self.auth_provider = auth_provider
        self.default_headers: dict[str, str] = validate_headers_mapping(default_headers)

    async def aclose(self) -> None:
        """Close any internally owned HTTP client."""
        if self._owned_transport is not None:
            self._owned_transport.close()

    async def list_documents(
        self,
        *,
        q: Mapping[str, Any] | str | None = None,
        limit: int | None = None,
        offset: int | None = None,
        order_by: str | None = None,
        context: Any = None,
    ) -> dict[str, Any]:
        """List duality view documents with optional ORDS QBE ``q``, ``limit``, ``offset``, and ``orderBy``."""
        query: dict[str, str] = {}
        if q is not None:
            query["q"] = encode_qbe_param(q)
        if limit is not None:
            query["limit"] = str(limit)
        if offset is not None:
            query["offset"] = str(offset)
        if order_by is not None:
            query["orderBy"] = order_by
        url = self._collection_url()
        if query:
            url = f"{url}?{urllib.parse.urlencode(query)}"
        return await self._dispatch("GET", url, {"Accept": "application/json"}, context=context)

    async def get_document(self, id: str | int, context: Any = None) -> dict[str, Any]:
        """Fetch a duality view document by its root key."""
        url = self._item_url(id)
        return await self._dispatch("GET", url, {"Accept": "application/json"}, context=context)

    async def create_document(self, document: dict[str, Any], context: Any = None) -> dict[str, Any]:
        """Insert a new duality view document via ``POST <collection_url>``."""
        url = self._collection_url()
        return await self._dispatch(
            "POST",
            url,
            {"Content-Type": "application/json", "Accept": "application/json"},
            body=encode_json_bytes(document),
            context=context,
        )

    async def put_document(
        self, id: str | int, document: dict[str, Any], etag: str | None = None, context: Any = None
    ) -> dict[str, Any]:
        """Update a duality view document with optimistic concurrency ``If-Match`` ETag enforcement."""
        headers: dict[str, str] = {"Content-Type": "application/json", "Accept": "application/json"}
        self._apply_etag_header(headers, etag)
        url = self._item_url(id)
        return await self._dispatch("PUT", url, headers, body=encode_json_bytes(document), context=context)

    async def delete_document(
        self,
        id: str | int,
        *,
        etag: str | None = None,
        context: Any = None,
    ) -> dict[str, Any]:
        """Delete a duality view document by its root key with optional or required ``If-Match`` ETag."""
        headers: dict[str, str] = {"Accept": "application/json"}
        self._apply_etag_header(headers, etag)
        url = self._item_url(id)
        return await self._dispatch("DELETE", url, headers, context=context)

    def _collection_url(self) -> str:
        encoded_view = encode_path_segment(self.spec.view_name, name="view_name")
        if self.spec.schema_name is not None:
            encoded_schema = encode_path_segment(self.spec.schema_name, name="schema_name")
            split = urllib.parse.urlsplit(self.base_url)
            path_segments = [seg for seg in split.path.split("/") if seg]
            if len(path_segments) >= 2 and path_segments[-2].lower() == "ords":
                existing_schema = urllib.parse.unquote(path_segments[-1])
                if existing_schema.lower() == self.spec.schema_name.lower():
                    return f"{self.base_url}/{encoded_view}/"
                raise ValueError(
                    f"Conflicting ORDS schema: base_url targets {existing_schema!r} "
                    f"but DualityViewSpec specifies {self.spec.schema_name!r}"
                )
            if path_segments and path_segments[-1].lower() == "ords":
                return f"{self.base_url}/{encoded_schema}/{encoded_view}/"
            return f"{self.base_url}/ords/{encoded_schema}/{encoded_view}/"
        return f"{self.base_url}/{encoded_view}/"

    def _item_url(self, id: str | int) -> str:
        encoded_id = encode_path_segment(id, name="id")
        return f"{self._collection_url()}{encoded_id}"

    def _apply_etag_header(self, headers: dict[str, str], etag: str | None) -> None:
        raw: Any = etag
        if self.spec.etag_checked:
            if not isinstance(raw, str) or not raw.strip() or raw.strip() == "*":
                raise ValueError(f"Nonblank non-wildcard ETag is required for duality view {self.spec.view_name!r}")
            validate_header_value(raw, "If-Match ETag")
            headers["If-Match"] = raw.strip()
        elif raw is not None:
            if not isinstance(raw, str) or not raw.strip() or raw.strip() == "*":
                raise ValueError(f"Invalid ETag supplied for duality view {self.spec.view_name!r}")
            validate_header_value(raw, "If-Match ETag")
            headers["If-Match"] = raw.strip()

    async def _dispatch(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        *,
        body: bytes | None = None,
        context: Any = None,
    ) -> dict[str, Any]:
        merged = merge_headers_ci(self.default_headers, headers)
        if context is not None and getattr(context, "trace_context", None) is not None:
            inject_w3c_trace_context(context.trace_context, headers=merged)
        _, resp_body = await send_with_auth_retry(
            self.transport,
            method,
            url,
            merged,
            body=body,
            auth_provider=self.auth_provider,
        )
        if not resp_body:
            return {}
        res = decode_json(resp_body)
        return dict(res) if isinstance(res, dict) else {"data": res}
