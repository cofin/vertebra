"""Opt-in live Gemini and Vertex AI Decisions integration suite and offline env-config tests."""

import os
from collections.abc import Mapping

import msgspec
import pytest

from vertebra.agent.classifiers.gemini import (
    DEFAULT_GEMINI_DECISIONS_MODEL,
    VERTEX_DECISIONS_LOCATIONS,
    GeminiDecisionsClassifier,
)
from vertebra.agent.classifiers.types import Binary, BinaryAnswer, RefusalAnswer

_OPT_IN_ENV = "VERTEBRA_LIVE_DECISIONS"
_DEFAULT_VERTEX_LOCATION = "global"


class VertexDecisionsLiveConfig(msgspec.Struct, frozen=True):
    """Resolved live Vertex AI Decisions test configuration."""

    project: str
    location: str
    model: str
    priority: bool


class GeminiDecisionsLiveConfig(msgspec.Struct, frozen=True):
    """Resolved live Gemini Developer Decisions test configuration."""

    model: str
    api_key: str


def _clean_env(environ: Mapping[str, str], key: str) -> str | None:
    """Return a stripped non-empty environment value or ``None``."""
    value = environ.get(key, "").strip()
    return value or None


def resolve_vertex_decisions_live_config(
    environ: Mapping[str, str] | None = None,
) -> VertexDecisionsLiveConfig | None:
    """Resolve live Vertex AI Decisions config only when ``VERTEBRA_LIVE_DECISIONS=1`` and project are set."""
    env = os.environ if environ is None else environ
    if _clean_env(env, _OPT_IN_ENV) != "1":
        return None
    project = (
        _clean_env(env, "VERTEBRA_LIVE_DECISIONS_PROJECT")
        or _clean_env(env, "GOOGLE_CLOUD_PROJECT")
        or _clean_env(env, "GCP_PROJECT")
    )
    if project is None:
        return None
    location = _clean_env(env, "VERTEBRA_LIVE_DECISIONS_LOCATION") or _DEFAULT_VERTEX_LOCATION
    if location not in VERTEX_DECISIONS_LOCATIONS:
        msg = f"VERTEBRA_LIVE_DECISIONS_LOCATION must be one of {sorted(VERTEX_DECISIONS_LOCATIONS)}, got {location!r}"
        raise ValueError(msg)
    return VertexDecisionsLiveConfig(
        project=project,
        location=location,
        model=_clean_env(env, "VERTEBRA_LIVE_DECISIONS_VERTEX_MODEL") or DEFAULT_GEMINI_DECISIONS_MODEL,
        priority=_clean_env(env, "VERTEBRA_LIVE_DECISIONS_PRIORITY") == "1",
    )


def resolve_gemini_decisions_live_config(
    environ: Mapping[str, str] | None = None,
) -> GeminiDecisionsLiveConfig | None:
    """Resolve live Gemini Developer Decisions config only when ``VERTEBRA_LIVE_DECISIONS=1`` and API key are set."""
    env = os.environ if environ is None else environ
    if _clean_env(env, _OPT_IN_ENV) != "1":
        return None
    api_key = _clean_env(env, "GEMINI_API_KEY") or _clean_env(env, "GOOGLE_API_KEY")
    if api_key is None:
        return None
    return GeminiDecisionsLiveConfig(
        model=_clean_env(env, "VERTEBRA_LIVE_DECISIONS_MODEL") or DEFAULT_GEMINI_DECISIONS_MODEL,
        api_key=api_key,
    )


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.anyio
async def test_live_vertex_decisions_binary_classification() -> None:
    """Verify live Vertex AI Decisions endpoint classifies a synthetic binary probe."""
    if _clean_env(os.environ, _OPT_IN_ENV) != "1":
        pytest.skip("Set VERTEBRA_LIVE_DECISIONS=1 and a GCP project to run live Vertex AI Decisions tests.")
    cfg = resolve_vertex_decisions_live_config()
    if cfg is None:
        pytest.skip(
            "Missing Vertex configuration: set GOOGLE_CLOUD_PROJECT or VERTEBRA_LIVE_DECISIONS_PROJECT "
            "with VERTEBRA_LIVE_DECISIONS=1."
        )

    async with GeminiDecisionsClassifier(
        model=cfg.model,
        vertexai=True,
        project=cfg.project,
        location=cfg.location,
        priority=cfg.priority,
    ) as classifier:
        response = await classifier.classify(
            input="Synthetic smoke check: status OK.",
            questions={
                "is_healthy": Binary(
                    instructions="Does this synthetic message report a healthy status?",
                    true_description="Reports OK or healthy status.",
                )
            },
        )

    answer = response.answers["is_healthy"]
    assert not isinstance(answer, RefusalAnswer), f"Endpoint refused synthetic probe with code={answer.code}"
    assert isinstance(answer, BinaryAnswer)
    assert 0.0 <= answer.probability <= 1.0


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.anyio
async def test_live_gemini_developer_decisions_binary_classification() -> None:
    """Verify live Gemini Developer Decisions endpoint classifies a synthetic binary probe."""
    if _clean_env(os.environ, _OPT_IN_ENV) != "1":
        pytest.skip("Set VERTEBRA_LIVE_DECISIONS=1 and GEMINI_API_KEY to run live Gemini Developer Decisions tests.")
    cfg = resolve_gemini_decisions_live_config()
    if cfg is None:
        pytest.skip(
            "Missing Developer configuration: set GEMINI_API_KEY or GOOGLE_API_KEY with VERTEBRA_LIVE_DECISIONS=1."
        )

    async with GeminiDecisionsClassifier(
        model=cfg.model,
        vertexai=False,
        api_key=cfg.api_key,
    ) as classifier:
        response = await classifier.classify(
            input="Synthetic smoke check: status OK.",
            questions={
                "is_healthy": Binary(
                    instructions="Does this synthetic message report a healthy status?",
                    true_description="Reports OK or healthy status.",
                )
            },
        )

    answer = response.answers["is_healthy"]
    assert not isinstance(answer, RefusalAnswer), f"Endpoint refused synthetic probe with code={answer.code}"
    assert isinstance(answer, BinaryAnswer)
    assert 0.0 <= answer.probability <= 1.0


@pytest.mark.parametrize(
    "environ",
    [
        {},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "1", "GOOGLE_CLOUD_PROJECT": "demo-project"},
        {"VERTEBRA_LIVE_DECISIONS": "0", "GOOGLE_CLOUD_PROJECT": "demo-project"},
        {"GOOGLE_CLOUD_PROJECT": "demo-project"},
        {"VERTEBRA_LIVE_DECISIONS": "1"},
        {"VERTEBRA_LIVE_DECISIONS": "1", "GOOGLE_CLOUD_PROJECT": "   "},
    ],
)
def test_resolve_vertex_decisions_live_config_skips_unless_opted_in_and_configured(
    environ: dict[str, str],
) -> None:
    """Vertex Decisions live config stays disabled independently of embeddings unless VERTEBRA_LIVE_DECISIONS=1."""
    assert resolve_vertex_decisions_live_config(environ) is None


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        (
            {"VERTEBRA_LIVE_DECISIONS": "1", "GOOGLE_CLOUD_PROJECT": "example-project"},
            VertexDecisionsLiveConfig(
                project="example-project",
                location="global",
                model="gemini-decision-2",
                priority=False,
            ),
        ),
        (
            {
                "VERTEBRA_LIVE_DECISIONS": "1",
                "VERTEBRA_LIVE_DECISIONS_PROJECT": "override-project",
                "GOOGLE_CLOUD_PROJECT": "fallback-project",
                "VERTEBRA_LIVE_DECISIONS_LOCATION": "us",
                "VERTEBRA_LIVE_DECISIONS_VERTEX_MODEL": "gemini-decision-2-custom",
                "VERTEBRA_LIVE_DECISIONS_PRIORITY": "1",
            },
            VertexDecisionsLiveConfig(
                project="override-project",
                location="us",
                model="gemini-decision-2-custom",
                priority=True,
            ),
        ),
    ],
)
def test_resolve_vertex_decisions_live_config_parses_populated_env(
    environ: dict[str, str],
    expected: VertexDecisionsLiveConfig,
) -> None:
    """Vertex Decisions live config resolves project precedence, location, model, and priority."""
    assert resolve_vertex_decisions_live_config(environ) == expected


def test_resolve_vertex_decisions_live_config_rejects_invalid_location() -> None:
    """Invalid VERTEBRA_LIVE_DECISIONS_LOCATION raises ValueError separately from protocol failures."""
    environ = {
        "VERTEBRA_LIVE_DECISIONS": "1",
        "GOOGLE_CLOUD_PROJECT": "example-project",
        "VERTEBRA_LIVE_DECISIONS_LOCATION": "us-central1",
    }
    with pytest.raises(ValueError, match="VERTEBRA_LIVE_DECISIONS_LOCATION"):
        resolve_vertex_decisions_live_config(environ)


@pytest.mark.parametrize(
    "environ",
    [
        {},
        {"VERTEBRA_LIVE_GCP_EMBEDDINGS": "1", "GEMINI_API_KEY": "test-token-placeholder"},
        {"VERTEBRA_LIVE_DECISIONS": "0", "GEMINI_API_KEY": "test-token-placeholder"},
        {"GEMINI_API_KEY": "test-token-placeholder"},
        {"VERTEBRA_LIVE_DECISIONS": "1"},
        {"VERTEBRA_LIVE_DECISIONS": "1", "GEMINI_API_KEY": "   "},
    ],
)
def test_resolve_gemini_decisions_live_config_skips_unless_opted_in_and_configured(
    environ: dict[str, str],
) -> None:
    """Gemini Developer Decisions live config requires VERTEBRA_LIVE_DECISIONS=1 and an API key."""
    assert resolve_gemini_decisions_live_config(environ) is None


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        (
            {"VERTEBRA_LIVE_DECISIONS": "1", "GEMINI_API_KEY": "test-token-placeholder"},
            GeminiDecisionsLiveConfig(model="gemini-decision-2", api_key="test-token-placeholder"),
        ),
        (
            {
                "VERTEBRA_LIVE_DECISIONS": "1",
                "GOOGLE_API_KEY": "test-token-placeholder",
                "VERTEBRA_LIVE_DECISIONS_MODEL": "gemini-decision-2-custom",
            },
            GeminiDecisionsLiveConfig(model="gemini-decision-2-custom", api_key="test-token-placeholder"),
        ),
    ],
)
def test_resolve_gemini_decisions_live_config_parses_populated_env(
    environ: dict[str, str],
    expected: GeminiDecisionsLiveConfig,
) -> None:
    """Gemini Developer Decisions live config supports GEMINI_API_KEY, GOOGLE_API_KEY, and model override."""
    assert resolve_gemini_decisions_live_config(environ) == expected
