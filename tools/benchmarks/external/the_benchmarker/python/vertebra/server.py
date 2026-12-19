"""The Benchmarker v2 benchmark server application for Vertebra on port 3000."""

import hashlib
import math
from urllib.parse import parse_qsl, unquote

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.framework.app import Vertebra
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = ("app", "create_app")

_JSON_HEADERS: list[tuple[str, str]] = [("content-type", "application/json")]
_ALLOWED_JSON_TYPES: frozenset[str] = frozenset(
    {
        "application/json",
        "text/x-json",
        "application/jsonrequest",
    }
)
_SERIALIZATION_COUNT = 100
_DESERIALIZATION_ITEM_COUNT = 100
_DESERIALIZATION_MAX_ID = 1_000_000


def _is_json_content_type(raw_content_type: str | None) -> bool:
    """Return True when ``raw_content_type`` selects an accepted JSON media type."""
    if not raw_content_type:
        return False
    media_type = raw_content_type.split(";", 1)[0].strip().lower()
    if media_type in _ALLOWED_JSON_TYPES:
        return True
    type_part, sep, subtype_part = media_type.partition("/")
    if not sep or not type_part or "/" in subtype_part:
        return False
    if any(ch.isspace() for ch in media_type):
        return False
    return subtype_part.endswith("+json") and len(subtype_part) > 5


def _has_valid_multipart_boundary(raw_params: str) -> bool:
    """Return True when ``raw_params`` contains one valid non-empty multipart boundary."""
    found: str | None = None
    for segment in raw_params.split(";"):
        key, eq, value = segment.partition("=")
        if not eq or key.strip().lower() != "boundary":
            continue
        if found is not None:
            return False
        cleaned = value.strip()
        if cleaned.startswith('"'):
            if len(cleaned) < 2 or not cleaned.endswith('"'):
                return False
            cleaned = cleaned[1:-1]
        elif any(ch.isspace() for ch in cleaned):
            return False
        if not (1 <= len(cleaned) <= 70):
            return False
        found = cleaned
    return found is not None


def _parse_item_id(raw_id: object) -> int | None:
    """Validate and coerce an item ``id`` as an int or finite integral float in ``[0, 1_000_000]``."""
    if isinstance(raw_id, bool):
        return None
    if isinstance(raw_id, int):
        item_id = raw_id
    elif isinstance(raw_id, float):
        if not math.isfinite(raw_id) or not raw_id.is_integer():
            return None
        item_id = int(raw_id)
    else:
        return None
    if item_id < 0 or item_id > _DESERIALIZATION_MAX_ID:
        return None
    return item_id


def create_app() -> Vertebra:
    """Create the self-contained Vertebra application for The Benchmarker ``.spec/v2``."""
    application = Vertebra()

    @application.get("/")
    def index() -> Response:
        """Return an empty ``200`` response for the root benchmark probe."""
        return Response(200, b"")

    @application.get("/user")
    def missing_user_id() -> Response:
        """Return ``404`` when ``GET /user`` omits the required ``{id}`` path segment."""
        return Response(404, b"")

    @application.get("/user/{id}")
    def get_user(request: Request) -> Response:
        """Percent-decode ``{id}`` and require exactly 8 ASCII digits."""
        raw_id = request.path_params.get("id", "")
        try:
            decoded_id = unquote(raw_id, errors="strict")
        except UnicodeDecodeError:
            return Response(400, b"")
        if len(decoded_id) != 8 or not (decoded_id.isascii() and decoded_id.isdigit()):
            return Response(400, b"")
        return Response(200, encode_json_bytes({"id": decoded_id}), _JSON_HEADERS)

    @application.post("/user")
    def create_user() -> Response:
        """Return an empty ``200`` response for ``POST /user``."""
        return Response(200, b"")

    @application.get("/serialization")
    def serialization(request: Request) -> Response:
        r"""Validate ``seed`` from the raw query string and emit 100 ``{\"seed\": seed}`` items."""
        raw_query_bytes = request.raw_query
        if not raw_query_bytes:
            return Response(400, b"")
        try:
            raw_query = raw_query_bytes.decode("ascii")
            pairs = parse_qsl(
                raw_query,
                keep_blank_values=True,
                strict_parsing=True,
                errors="strict",
            )
        except (UnicodeDecodeError, ValueError):
            return Response(400, b"")
        if len(pairs) != 1:
            return Response(400, b"")
        key, seed = pairs[0]
        if key != "seed" or len(seed) != 8 or not (seed.isascii() and seed.islower() and seed.isalpha()):
            return Response(400, b"")
        payload = [{"seed": seed} for _ in range(_SERIALIZATION_COUNT)]
        return Response(200, encode_json_bytes(payload), _JSON_HEADERS)

    @application.post("/deserialization")
    def deserialization(request: Request) -> Response:
        """Check JSON ``Content-Type`` before parsing, reject query params, and sum 100 item IDs."""
        if not _is_json_content_type(request.headers.get("content-type")):
            return Response(415, b"")
        if request.raw_query:
            return Response(400, b"")
        raw_body = request.body
        if not raw_body:
            return Response(400, b"")
        try:
            payload = decode_json(raw_body)
        except (msgspec.DecodeError, msgspec.ValidationError, ValueError):
            return Response(400, b"")
        if not isinstance(payload, dict):
            return Response(400, b"")
        items = payload.get("items")
        if not isinstance(items, list) or len(items) != _DESERIALIZATION_ITEM_COUNT:
            return Response(400, b"")
        checksum = 0
        for item in items:
            if not isinstance(item, dict) or "id" not in item:
                return Response(400, b"")
            item_id = _parse_item_id(item["id"])
            if item_id is None:
                return Response(400, b"")
            checksum += item_id
        return Response(
            200,
            encode_json_bytes({"count": _DESERIALIZATION_ITEM_COUNT, "checksum": checksum}),
            _JSON_HEADERS,
        )

    @application.post("/upload")
    def upload(request: Request) -> Response:
        """Validate ``multipart/form-data`` and compute SHA-256 and edge bytes for one ``file`` part."""
        raw_content_type = request.headers.get("content-type")
        if not raw_content_type:
            return Response(415, b"")
        media_type, _, raw_params = raw_content_type.partition(";")
        if media_type.strip().lower() != "multipart/form-data":
            return Response(415, b"")
        if not _has_valid_multipart_boundary(raw_params):
            return Response(400, b"")
        try:
            parts = request.parse_multipart()
        except ValueError:
            return Response(400, b"")
        uploaded_files: list[bytes] = []
        for name, filename, _part_ct, value, _is_file in parts:
            if name != "file":
                continue
            if filename is None:
                return Response(400, b"")
            if filename == "":
                continue
            file_bytes = value if isinstance(value, bytes) else value.encode("utf-8")
            uploaded_files.append(file_bytes)
        if len(uploaded_files) != 1:
            return Response(400, b"")
        data = uploaded_files[0]
        digest = hashlib.sha256(data).hexdigest()
        if not data:
            response_payload: dict[str, int | str | None] = {
                "first_byte": None,
                "last_byte": None,
                "checksum": digest,
            }
        else:
            response_payload = {
                "first_byte": data[0],
                "last_byte": data[-1],
                "checksum": digest,
            }
        return Response(200, encode_json_bytes(response_payload), _JSON_HEADERS)

    return application


app = create_app()
