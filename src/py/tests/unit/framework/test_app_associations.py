"""Verify opt-in native app association documents through registered Vertebra routes."""

import pytest

from vertebra._vertebra import Request
from vertebra.framework import Vertebra
from vertebra.framework.auth import (
    AndroidAppAssociation,
    AppAssociations,
    AppAssociationsPlugin,
    AppleAppAssociation,
    mount_app_associations,
)
from vertebra.framework.di import TypeDependency
from vertebra.server._dispatch import compile_handler_spec
from vertebra.utils.serializers import decode_json

APPLE_PATH = "/.well-known/apple-app-site-association"
ANDROID_PATH = "/.well-known/assetlinks.json"


def _associations() -> AppAssociations:
    return AppAssociations(
        apple=(
            AppleAppAssociation(
                team_id="AB12CDE345", bundle_id="com.example.mobile", link_paths=("/signin/callback/*",)
            ),
        ),
        android=(
            AndroidAppAssociation(
                package_name="com.example.mobile",
                sha256_cert_fingerprints=("ab" * 32,),
                handle_all_urls=True,
            ),
        ),
    )


def _invoke(
    app: Vertebra, path: str, headers: list[tuple[str, str]] | None = None
) -> tuple[int, dict[str, str], bytes]:
    entry = next(info for info in app.handler_index.values() if info.path == path)
    request = Request.from_parts("GET", entry.path, b"", handler_id=entry.handler_id, headers=headers)
    status, response_headers, body = compile_handler_spec(app._handlers[entry.handler_id]).invoker(request)
    return status, dict(response_headers), body


def test_native_app_associations_publish_exact_paths_and_documents() -> None:
    """Return well-known documents with JSON media type, ETag, cache policy, and no redirect."""
    app = Vertebra()
    assert not {APPLE_PATH, ANDROID_PATH}.intersection(info.path for info in app.handler_index.values())
    mount_app_associations(app, _associations())
    documents = {}
    for path in (APPLE_PATH, ANDROID_PATH):
        status, headers, body = _invoke(app, path)
        assert status == 200 and isinstance(body, bytes)
        assert headers["Content-Type"] == "application/json"
        assert headers["Cache-Control"] == "public, max-age=300"
        assert headers["ETag"].startswith('"') and len(headers["ETag"]) == 66
        assert "Location" not in headers
        documents[path] = decode_json(body)

    assert documents[APPLE_PATH]["webcredentials"] == {"apps": ["AB12CDE345.com.example.mobile"]}
    assert documents[APPLE_PATH]["applinks"]["details"] == [
        {"appIDs": ["AB12CDE345.com.example.mobile"], "components": [{"/": "/signin/callback/*"}]},
    ]
    assert documents[ANDROID_PATH] == [
        {
            "relation": ["delegate_permission/common.handle_all_urls", "delegate_permission/common.get_login_creds"],
            "target": {
                "namespace": "android_app",
                "package_name": "com.example.mobile",
                "sha256_cert_fingerprints": [":".join(["AB"] * 32)],
            },
        },
    ]


@pytest.mark.parametrize("path", [APPLE_PATH, ANDROID_PATH])
def test_association_routes_answer_conditional_requests(path: str) -> None:
    """A request carrying the served ETag returns 304 with the same ETag and an empty body."""
    app = Vertebra()
    mount_app_associations(app, _associations())
    _, headers, _ = _invoke(app, path)
    status, revalidated, body = _invoke(app, path, [("if-none-match", f"W/{headers['ETag']}")])
    assert (status, body) == (304, b"")
    assert revalidated["ETag"] == headers["ETag"]


def test_association_documents_are_published_on_the_app() -> None:
    """Both documents appear in `Vertebra.discovery_documents` with the route bodies and ETags."""
    app = Vertebra()
    mount_app_associations(app, _associations())
    published = {document.path: document for document in app.discovery_documents}
    assert set(published) == {APPLE_PATH, ANDROID_PATH}
    for path, document in published.items():
        _, headers, body = _invoke(app, path)
        assert document.body == body
        assert document.etag == headers["ETag"]


def test_native_apps_validate_config_and_keep_existing_route_on_conflict() -> None:
    """Reject malformed identifiers and accidental replacement of a discovery route."""
    with pytest.raises(ValueError, match="Apple Team ID"):
        AppleAppAssociation(team_id="wrong", bundle_id="com.example.mobile")
    with pytest.raises(ValueError, match="SHA-256"):
        AndroidAppAssociation(package_name="com.example.mobile", sha256_cert_fingerprints=("bad",))

    app = Vertebra()

    @app.get(APPLE_PATH)
    async def existing() -> str:
        return "Existing app association"

    with pytest.raises(ValueError, match="already registered"):
        mount_app_associations(
            app,
            AppAssociations(apple=(AppleAppAssociation(team_id="AB12CDE345", bundle_id="com.example.mobile"),)),
        )
    assert len(app.handler_index) == 1
    assert app.discovery_documents == ()


def test_app_associations_plugin_publishes_routes_di_and_rejects_conflicts() -> None:
    """AppAssociationsPlugin wires AppAssociations into state, DI, discovery documents, and well-known GET routes."""
    associations = _associations()
    plugin = AppAssociationsPlugin(associations)
    app = Vertebra(plugins=[plugin])

    @app.get("/assoc-summary")
    def summary(cfg: TypeDependency[AppAssociations]) -> dict[str, int]:
        return {"apple": len(cfg.apple), "android": len(cfg.android)}

    assert app.plugins.get(AppAssociationsPlugin) is plugin
    assert app.state["app_associations"] is associations
    assert app.app_di_context is not None
    assert app.app_di_context.solve_sync(AppAssociations) is associations
    assert app.app_di_context.solve_sync("app_associations") is associations

    apple_status, apple_headers, apple_body = _invoke(app, APPLE_PATH)
    assert apple_status == 200
    assert apple_headers["Content-Type"] == "application/json"
    assert decode_json(apple_body)["webcredentials"] == {"apps": ["AB12CDE345.com.example.mobile"]}

    android_status, _, android_body = _invoke(app, ANDROID_PATH)
    assert android_status == 200
    assert decode_json(android_body)[0]["target"]["package_name"] == "com.example.mobile"

    summary_entry = next(info for info in app.handler_index.values() if info.path == "/assoc-summary")
    summary_req = Request.from_parts("GET", "/assoc-summary", b"", handler_id=summary_entry.handler_id)
    summary_payload = compile_handler_spec(app._handlers[summary_entry.handler_id]).invoker(summary_req)
    assert summary_payload == {"apple": 1, "android": 1}

    @pytest.mark.anyio
    async def existing() -> str:
        return "conflict"

    conflict_app = Vertebra()
    conflict_app.get(APPLE_PATH)(existing)
    with pytest.raises(ValueError, match="already registered"):
        conflict_app.register(AppAssociationsPlugin(associations))
