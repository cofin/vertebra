"""Opt-in live Google Cloud embeddings integration suite and offline env-config tests."""

import base64
import math
import os
from collections.abc import Mapping

import msgspec
import pytest

from vertebra._vertebra import AsyncGcpIdTokenCache, SyncGcpIdTokenCache, VectorBatchView, VectorView
from vertebra.embeddings import GeminiEmbedder, MultimodalPart, VertexEmbedder

_OPT_IN_ENV = "VERTEBRA_LIVE_GCP_EMBEDDINGS"
_DEFAULT_LOCATION = "us-central1"
_DEFAULT_MULTIMODAL_LOCATION = "global"
_DEFAULT_MODEL = "gemini-embedding-001"
_DEFAULT_MULTIMODAL_MODEL = "gemini-embedding-2"
_DEFAULT_DIMENSIONS = 768
_TINY_PNG: bytes = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="
)


class VertexLiveConfig(msgspec.Struct, frozen=True):
    """Resolved live Vertex AI embedding test configuration."""

    project: str
    location: str
    model: str
    dimensions: int
    quota_project_id: str | None
    target_service_account: str | None
    multimodal_model: str | None
    multimodal_location: str
    gcs_uri: str | None


class GeminiLiveConfig(msgspec.Struct, frozen=True):
    """Resolved live Gemini Developer API embedding test configuration."""

    model: str
    dimensions: int
    api_key: str | None
    use_adc: bool
    quota_project_id: str | None
    target_service_account: str | None
    multimodal_model: str | None


def resolve_vertex_live_config(environ: Mapping[str, str] | None = None) -> VertexLiveConfig | None:
    """Resolve live Vertex AI embedding config when ``VERTEBRA_LIVE_GCP_EMBEDDINGS=1`` and a project are set."""
    env = os.environ if environ is None else environ
    if _clean_env(env, _OPT_IN_ENV) != "1":
        return None
    project = (
        _clean_env(env, "VERTEBRA_LIVE_GCP_PROJECT")
        or _clean_env(env, "GOOGLE_CLOUD_PROJECT")
        or _clean_env(env, "GCP_PROJECT")
    )
    if project is None:
        return None
    dimensions = _parse_dimensions(env)
    multimodal_model = _clean_env(env, "VERTEBRA_LIVE_GCP_VERTEX_MULTIMODAL_MODEL")
    if multimodal_model is None and _clean_env(env, "VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL") == "1":
        multimodal_model = _DEFAULT_MULTIMODAL_MODEL
    explicit_location = _clean_env(env, "VERTEBRA_LIVE_GCP_LOCATION")
    location = explicit_location or _DEFAULT_LOCATION
    multimodal_location = (
        _clean_env(env, "VERTEBRA_LIVE_GCP_VERTEX_MULTIMODAL_LOCATION")
        or explicit_location
        or (_DEFAULT_MULTIMODAL_LOCATION if multimodal_model == _DEFAULT_MULTIMODAL_MODEL else location)
    )
    return VertexLiveConfig(
        project=project,
        location=location,
        model=_clean_env(env, "VERTEBRA_LIVE_GCP_VERTEX_MODEL") or _DEFAULT_MODEL,
        dimensions=dimensions,
        quota_project_id=_clean_env(env, "VERTEBRA_LIVE_GCP_QUOTA_PROJECT"),
        target_service_account=_clean_env(env, "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT"),
        multimodal_model=multimodal_model,
        multimodal_location=multimodal_location,
        gcs_uri=_clean_env(env, "VERTEBRA_LIVE_GCP_EMBEDDINGS_GCS_URI"),
    )


def resolve_gemini_live_config(environ: Mapping[str, str] | None = None) -> GeminiLiveConfig | None:
    """Resolve live Gemini gRPC embedding config when ``VERTEBRA_LIVE_GCP_EMBEDDINGS=1`` and auth are set."""
    env = os.environ if environ is None else environ
    if _clean_env(env, _OPT_IN_ENV) != "1":
        return None
    use_adc = _clean_env(env, "VERTEBRA_LIVE_GCP_GEMINI_USE_ADC") == "1"
    api_key = None if use_adc else (_clean_env(env, "GEMINI_API_KEY") or _clean_env(env, "GOOGLE_API_KEY"))
    if api_key is None and not use_adc:
        return None
    dimensions = _parse_dimensions(env)
    multimodal_model = _clean_env(env, "VERTEBRA_LIVE_GCP_GEMINI_MULTIMODAL_MODEL")
    if multimodal_model is None and _clean_env(env, "VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL") == "1":
        multimodal_model = _DEFAULT_MULTIMODAL_MODEL
    return GeminiLiveConfig(
        model=_clean_env(env, "VERTEBRA_LIVE_GCP_GEMINI_MODEL") or _DEFAULT_MODEL,
        dimensions=dimensions,
        api_key=api_key,
        use_adc=use_adc,
        quota_project_id=_clean_env(env, "VERTEBRA_LIVE_GCP_QUOTA_PROJECT"),
        target_service_account=_clean_env(env, "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT"),
        multimodal_model=multimodal_model,
    )


def resolve_oidc_live_audience(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve the live OIDC ID token audience when ``VERTEBRA_LIVE_GCP_EMBEDDINGS=1`` is set."""
    env = os.environ if environ is None else environ
    if _clean_env(env, _OPT_IN_ENV) != "1":
        return None
    return _clean_env(env, "VERTEBRA_LIVE_GCP_OIDC_AUDIENCE")


def resolve_oidc_live_options(environ: Mapping[str, str] | None = None) -> dict[str, str] | None:
    """Resolve optional ``target_service_account`` and ``quota_project_id`` options for OIDC ID token caches."""
    env = os.environ if environ is None else environ
    options: dict[str, str] = {}
    target_service_account = _clean_env(env, "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT")
    if target_service_account is not None:
        options["target_service_account"] = target_service_account
    quota_project_id = _clean_env(env, "VERTEBRA_LIVE_GCP_QUOTA_PROJECT")
    if quota_project_id is not None:
        options["quota_project_id"] = quota_project_id
    return options or None


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.anyio
async def test_live_vertex_embedder_text_and_adc() -> None:
    """Verify live ``VertexEmbedder`` query and batch text embeddings over ADC."""
    cfg = resolve_vertex_live_config()
    if cfg is None:
        pytest.skip("Set VERTEBRA_LIVE_GCP_EMBEDDINGS=1 and a GCP project to run live Vertex AI embedding tests.")

    embedder = VertexEmbedder(
        model=cfg.model,
        dimensions=cfg.dimensions,
        project=cfg.project,
        location=cfg.location,
        quota_project_id=cfg.quota_project_id,
        target_service_account=cfg.target_service_account,
    )
    query_vec = await embedder.embed_query("vertebra live vertex embedding query")
    _assert_unit_vector(query_vec, cfg.dimensions)

    batch = await embedder.embed_many(
        ["vertebra live document one", "vertebra live document two"],
        task="document",
    )
    _assert_unit_batch(batch, 2, cfg.dimensions)


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.anyio
async def test_live_vertex_embedder_multimodal() -> None:
    """Verify live ``VertexEmbedder.embed_multimodal`` with inline PNG and optional GCS URI."""
    cfg = resolve_vertex_live_config()
    if cfg is None or cfg.multimodal_model is None:
        pytest.skip(
            "Set VERTEBRA_LIVE_GCP_EMBEDDINGS=1, a GCP project, and VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL=1 "
            "to run live Vertex multimodal tests."
        )

    embedder = VertexEmbedder(
        model=cfg.multimodal_model,
        dimensions=cfg.dimensions,
        project=cfg.project,
        location=cfg.multimodal_location,
        quota_project_id=cfg.quota_project_id,
        target_service_account=cfg.target_service_account,
    )
    parts: list[MultimodalPart] = [
        MultimodalPart(data=_TINY_PNG, mime_type="image/png", text="vertebra live test"),
    ]
    if cfg.gcs_uri is not None:
        gcs_mime_type = _clean_env(os.environ, "VERTEBRA_LIVE_GCP_EMBEDDINGS_GCS_MIME_TYPE") or "image/png"
        parts.append(MultimodalPart(uri=cfg.gcs_uri, mime_type=gcs_mime_type))

    batch = await embedder.embed_multimodal(parts, task="document")
    _assert_unit_batch(batch, len(parts), cfg.dimensions)


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.anyio
async def test_live_gemini_embedder_grpc_and_multimodal(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify live ``GeminiEmbedder`` gRPC query, batch, and opt-in inline multimodal embeddings."""
    cfg = resolve_gemini_live_config()
    if cfg is None:
        pytest.skip(
            "Set VERTEBRA_LIVE_GCP_EMBEDDINGS=1 and GEMINI_API_KEY (or VERTEBRA_LIVE_GCP_GEMINI_USE_ADC=1) "
            "to run live Gemini embedding tests."
        )
    if cfg.use_adc:
        monkeypatch.delenv("GEMINI_API_KEY", raising=False)
        monkeypatch.delenv("GOOGLE_API_KEY", raising=False)

    embedder = GeminiEmbedder(
        model=cfg.model,
        dimensions=cfg.dimensions,
        api_key=cfg.api_key,
        quota_project_id=cfg.quota_project_id,
        target_service_account=cfg.target_service_account,
    )
    query_vec = await embedder.embed_query("vertebra live gemini embedding query")
    _assert_unit_vector(query_vec, cfg.dimensions)

    batch = await embedder.embed_many(
        ["vertebra gemini document one", "vertebra gemini document two"],
        task="document",
    )
    _assert_unit_batch(batch, 2, cfg.dimensions)

    if cfg.multimodal_model is not None:
        mm_embedder = GeminiEmbedder(
            model=cfg.multimodal_model,
            dimensions=cfg.dimensions,
            api_key=cfg.api_key,
            quota_project_id=cfg.quota_project_id,
            target_service_account=cfg.target_service_account,
        )
        mm_batch = await mm_embedder.embed_multimodal(
            [MultimodalPart(data=_TINY_PNG, mime_type="image/png", text="vertebra live test")],
            task="document",
        )
        _assert_unit_batch(mm_batch, 1, cfg.dimensions)


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.anyio
async def test_live_gcp_oidc_id_token_cache() -> None:
    """Verify live ``SyncGcpIdTokenCache`` and ``AsyncGcpIdTokenCache`` resolve 3-segment OIDC JWTs."""
    audience = resolve_oidc_live_audience()
    if audience is None:
        pytest.skip(
            "Set VERTEBRA_LIVE_GCP_EMBEDDINGS=1 and VERTEBRA_LIVE_GCP_OIDC_AUDIENCE "
            "to run live GCP OIDC ID token tests."
        )

    options = resolve_oidc_live_options()
    sync_cache = SyncGcpIdTokenCache(options=options)
    sync_snap = sync_cache.get_token(audience)
    assert sync_snap.audience == audience
    assert len(sync_snap.id_token.split(".")) == 3

    async_cache = AsyncGcpIdTokenCache(options=options)
    async_snap = await async_cache.get_token(audience)
    assert async_snap.audience == audience
    assert len(async_snap.id_token.split(".")) == 3


@pytest.mark.parametrize(
    "environ",
    [
        {},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "0", "GOOGLE_CLOUD_PROJECT": "demo-project"},
        {"GOOGLE_CLOUD_PROJECT": "demo-project"},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "1"},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "1", "GOOGLE_CLOUD_PROJECT": "   "},
    ],
)
def test_resolve_vertex_live_config_returns_none_when_disabled_or_incomplete(environ: dict[str, str]) -> None:
    """Verify ``resolve_vertex_live_config`` stays disabled without explicit opt-in and project."""
    assert resolve_vertex_live_config(environ) is None


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "GOOGLE_CLOUD_PROJECT": "example-project",
            },
            VertexLiveConfig(
                project="example-project",
                location="us-central1",
                model="gemini-embedding-001",
                dimensions=768,
                quota_project_id=None,
                target_service_account=None,
                multimodal_model=None,
                multimodal_location="us-central1",
                gcs_uri=None,
            ),
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "VERTEBRA_LIVE_GCP_PROJECT": "override-project",
                "GOOGLE_CLOUD_PROJECT": "fallback-project",
                "VERTEBRA_LIVE_GCP_LOCATION": "europe-west4",
                "VERTEBRA_LIVE_GCP_VERTEX_MODEL": "text-embedding-005",
                "VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS": "256",
                "VERTEBRA_LIVE_GCP_QUOTA_PROJECT": "quota-project",
                "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT": "embed-sa@example.iam.gserviceaccount.com",
                "VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL": "1",
                "VERTEBRA_LIVE_GCP_EMBEDDINGS_GCS_URI": "gs://example-bucket/sample.png",
            },
            VertexLiveConfig(
                project="override-project",
                location="europe-west4",
                model="text-embedding-005",
                dimensions=256,
                quota_project_id="quota-project",
                target_service_account="embed-sa@example.iam.gserviceaccount.com",
                multimodal_model="gemini-embedding-2",
                multimodal_location="europe-west4",
                gcs_uri="gs://example-bucket/sample.png",
            ),
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "GOOGLE_CLOUD_PROJECT": "example-project",
                "VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL": "1",
            },
            VertexLiveConfig(
                project="example-project",
                location="us-central1",
                model="gemini-embedding-001",
                dimensions=768,
                quota_project_id=None,
                target_service_account=None,
                multimodal_model="gemini-embedding-2",
                multimodal_location="global",
                gcs_uri=None,
            ),
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "GCP_PROJECT": "legacy-gcp-project",
                "VERTEBRA_LIVE_GCP_VERTEX_MULTIMODAL_MODEL": "gemini-embedding-2-custom",
            },
            VertexLiveConfig(
                project="legacy-gcp-project",
                location="us-central1",
                model="gemini-embedding-001",
                dimensions=768,
                quota_project_id=None,
                target_service_account=None,
                multimodal_model="gemini-embedding-2-custom",
                multimodal_location="us-central1",
                gcs_uri=None,
            ),
        ),
    ],
)
def test_resolve_vertex_live_config_parses_populated_env(
    environ: dict[str, str],
    expected: VertexLiveConfig,
) -> None:
    """Verify ``resolve_vertex_live_config`` resolves project precedence, quota/impersonation, and multimodal options."""
    assert resolve_vertex_live_config(environ) == expected


@pytest.mark.parametrize("raw_dimensions", ["0", "-12", "not-an-int"])
def test_resolve_vertex_live_config_rejects_invalid_dimensions(raw_dimensions: str) -> None:
    """Verify non-positive or non-integer ``VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS`` raises ``ValueError``."""
    environ = {
        "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
        "GOOGLE_CLOUD_PROJECT": "example-project",
        "VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS": raw_dimensions,
    }
    with pytest.raises(ValueError, match="VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS"):
        resolve_vertex_live_config(environ)


@pytest.mark.parametrize(
    "environ",
    [
        {},
        {"GEMINI_API_KEY": "test-token-placeholder"},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "0", "GEMINI_API_KEY": "test-token-placeholder"},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "1"},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "1", "VERTEBRA_LIVE_GCP_GEMINI_USE_ADC": "0"},
    ],
)
def test_resolve_gemini_live_config_returns_none_when_disabled_or_unauthenticated(
    environ: dict[str, str],
) -> None:
    """Verify ``resolve_gemini_live_config`` stays disabled without opt-in and either an API key or ADC flag."""
    assert resolve_gemini_live_config(environ) is None


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "GEMINI_API_KEY": "test-token-placeholder",
            },
            GeminiLiveConfig(
                model="gemini-embedding-001",
                dimensions=768,
                api_key="test-token-placeholder",
                use_adc=False,
                quota_project_id=None,
                target_service_account=None,
                multimodal_model=None,
            ),
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "GOOGLE_API_KEY": "test-token-placeholder",
                "VERTEBRA_LIVE_GCP_GEMINI_MODEL": "gemini-embedding-2",
                "VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS": "512",
                "VERTEBRA_LIVE_GCP_EMBEDDINGS_MULTIMODAL": "1",
            },
            GeminiLiveConfig(
                model="gemini-embedding-2",
                dimensions=512,
                api_key="test-token-placeholder",
                use_adc=False,
                quota_project_id=None,
                target_service_account=None,
                multimodal_model="gemini-embedding-2",
            ),
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "GEMINI_API_KEY": "ignored-when-adc-explicit",
                "VERTEBRA_LIVE_GCP_GEMINI_USE_ADC": "1",
                "VERTEBRA_LIVE_GCP_QUOTA_PROJECT": "quota-project",
                "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT": "embed-sa@example.iam.gserviceaccount.com",
                "VERTEBRA_LIVE_GCP_GEMINI_MULTIMODAL_MODEL": "gemini-embedding-2-custom",
            },
            GeminiLiveConfig(
                model="gemini-embedding-001",
                dimensions=768,
                api_key=None,
                use_adc=True,
                quota_project_id="quota-project",
                target_service_account="embed-sa@example.iam.gserviceaccount.com",
                multimodal_model="gemini-embedding-2-custom",
            ),
        ),
    ],
)
def test_resolve_gemini_live_config_parses_api_key_and_adc_modes(
    environ: dict[str, str],
    expected: GeminiLiveConfig,
) -> None:
    """Verify ``resolve_gemini_live_config`` supports ``GEMINI_API_KEY``, ``GOOGLE_API_KEY``, and ADC mode."""
    assert resolve_gemini_live_config(environ) == expected


@pytest.mark.parametrize("raw_dimensions", ["0", "-1", "abc"])
def test_resolve_gemini_live_config_rejects_invalid_dimensions(raw_dimensions: str) -> None:
    """Verify ``resolve_gemini_live_config`` rejects invalid ``VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS`` values."""
    environ = {
        "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
        "VERTEBRA_LIVE_GCP_GEMINI_USE_ADC": "1",
        "VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS": raw_dimensions,
    }
    with pytest.raises(ValueError, match="VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS"):
        resolve_gemini_live_config(environ)


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({}, None),
        ({"VERTEBRA_LIVE_GCP_OIDC_AUDIENCE": "https://service.example.com"}, None),
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "0",
                "VERTEBRA_LIVE_GCP_OIDC_AUDIENCE": "https://service.example.com",
            },
            None,
        ),
        ({"VERTEBRA_LIVE_GCP_EMBEDDINGS": "1", "VERTEBRA_LIVE_GCP_OIDC_AUDIENCE": "   "}, None),
        (
            {
                "VERTEBRA_LIVE_GCP_EMBEDDINGS": "1",
                "VERTEBRA_LIVE_GCP_OIDC_AUDIENCE": " https://service.example.com ",
            },
            "https://service.example.com",
        ),
    ],
)
def test_resolve_oidc_live_audience(environ: dict[str, str], expected: str | None) -> None:
    """Verify ``resolve_oidc_live_audience`` returns the stripped audience only when opt-in is active."""
    assert resolve_oidc_live_audience(environ) == expected


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({}, None),
        (
            {
                "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT": "   ",
                "VERTEBRA_LIVE_GCP_QUOTA_PROJECT": "",
            },
            None,
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT": " embed-sa@example.iam.gserviceaccount.com ",
            },
            {"target_service_account": "embed-sa@example.iam.gserviceaccount.com"},
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_QUOTA_PROJECT": " quota-proj ",
            },
            {"quota_project_id": "quota-proj"},
        ),
        (
            {
                "VERTEBRA_LIVE_GCP_TARGET_SERVICE_ACCOUNT": "embed-sa@example.iam.gserviceaccount.com",
                "VERTEBRA_LIVE_GCP_QUOTA_PROJECT": "quota-proj",
            },
            {
                "target_service_account": "embed-sa@example.iam.gserviceaccount.com",
                "quota_project_id": "quota-proj",
            },
        ),
    ],
)
def test_resolve_oidc_live_options(environ: dict[str, str], expected: dict[str, str] | None) -> None:
    """Verify ``resolve_oidc_live_options`` builds token cache options for impersonation and quota project."""
    assert resolve_oidc_live_options(environ) == expected


def _clean_env(environ: Mapping[str, str], key: str) -> str | None:
    """Return a stripped non-empty environment value or ``None``."""
    value = environ.get(key, "").strip()
    return value or None


def _parse_dimensions(environ: Mapping[str, str]) -> int:
    """Parse ``VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS`` or raise ``ValueError`` on invalid input."""
    raw = _clean_env(environ, "VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS")
    if raw is None:
        return _DEFAULT_DIMENSIONS
    try:
        parsed = int(raw)
    except ValueError as exc:
        msg = f"VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS must be a positive integer, got {raw!r}"
        raise ValueError(msg) from exc
    if parsed <= 0:
        msg = f"VERTEBRA_LIVE_GCP_EMBEDDINGS_DIMENSIONS must be > 0, got {parsed}"
        raise ValueError(msg)
    return parsed


def _assert_unit_vector(vec: VectorView, expected_dimensions: int) -> None:
    """Assert ``vec`` has expected dimensionality, finite floats, and L2 norm near ``1.0``."""
    assert vec.dimensions == expected_dimensions
    values = vec.to_list()
    assert len(values) == expected_dimensions
    assert all(math.isfinite(val) for val in values)
    assert math.isclose(vec.norm(), 1.0, rel_tol=1e-3, abs_tol=1e-3)


def _assert_unit_batch(batch: VectorBatchView, expected_count: int, expected_dimensions: int) -> None:
    """Assert ``batch`` has ``expected_count`` finite unit vectors of ``expected_dimensions``."""
    assert batch.count == expected_count
    for idx in range(batch.count):
        _assert_unit_vector(batch[idx], expected_dimensions)
