"""Publish application discovery documents at active mount paths."""

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

import vertebra._vertebra as _native_ext
from vertebra._vertebra import discovery_publish

if TYPE_CHECKING:
    from vertebra.framework.app.core import Vertebra
    from vertebra.server._discovery import DiscoveryDocument

__all__ = (
    "activate_discovery",
    "is_discovery_shadowed",
    "publish_discovery_document",
    "send_discovery_document",
    "withdraw_discovery_document",
)
logger = logging.getLogger(__name__)
discovery_withdraw: Callable[[str, str], bool] = cast("Any", _native_ext).discovery_withdraw
normalize_request_path: Callable[[str], str] = cast("Any", _native_ext).normalize_request_path


def activate_discovery(app: "Vertebra", mount_path: str, *, ancestors: "tuple[Vertebra, ...]" = ()) -> None:
    """Serve this app's discovery documents under ``mount_path`` and send the stored ones there.

    A document the ingress rejects at the joined path is logged and skipped.

    Args:
        mount_path: Joined prefix the app is served at, ``""`` for the root.
        ancestors: Enclosing ``Vertebra`` apps, outermost first, whose documents take precedence.
    """
    with app._discovery_lock:
        if any(path == mount_path for path, _ancestors in app._mount_paths):
            return
        app._mount_paths = (*app._mount_paths, (mount_path, ancestors))
        documents = tuple(app._discovery_documents.items())
    for doc_path, document in documents:
        if is_discovery_shadowed(f"{mount_path}{doc_path}", ancestors):
            continue
        try:
            send_discovery_document(document, mount_path)
        except ValueError as exc:
            logger.warning("Skipped discovery document %s%s of %r: %s", mount_path, doc_path, app, exc)


def is_discovery_shadowed(full_path: str, ancestors: "tuple[Vertebra, ...]") -> bool:
    """Return whether an enclosing app holds a document served at ``full_path``."""
    for ancestor in ancestors:
        with ancestor._discovery_lock:
            if any(
                full_path.startswith(path) and full_path[len(path) :] in ancestor._discovery_documents
                for path, _ancestors in ancestor._mount_paths
            ):
                return True
    return False


def publish_discovery_document(app: "Vertebra", document: "DiscoveryDocument") -> bool:
    """Store a discovery document and hand it to the ingress under every path the app is served at."""
    normalized_path = normalize_request_path(document.path)
    with app._discovery_lock:
        app._discovery_documents[normalized_path] = document
        app._discovery_revision += 1
        mount_paths = app._mount_paths
    held = {
        mount_path: send_discovery_document(document, mount_path)
        for mount_path, ancestors in mount_paths
        if not is_discovery_shadowed(f"{mount_path}{normalized_path}", ancestors)
    }
    return bool(held) and all(held.values())


def send_discovery_document(document: "DiscoveryDocument", mount_path: str) -> bool:
    """Hand ``document`` to the ingress at ``mount_path`` joined with its normalized path."""
    doc_path = normalize_request_path(document.path)
    return discovery_publish(
        f"{mount_path}{doc_path}",
        document.body,
        document.content_type,
        document.etag,
        document.headers,
        document.preflight_headers,
    )


def withdraw_discovery_document(app: "Vertebra", path: str, *, keep_worker_fallback: bool = True) -> bool:
    """Withdraw a discovery document from the ingress cache."""
    normalized_path = normalize_request_path(path)
    with app._discovery_lock:
        existed = normalized_path in app._discovery_documents
        if not keep_worker_fallback and existed:
            del app._discovery_documents[normalized_path]
            app._discovery_revision += 1
        mount_paths = app._mount_paths
    withdrawn = False
    for mount_path, ancestors in mount_paths or (("", ()),):
        joined = f"{mount_path}{normalized_path}"
        if not is_discovery_shadowed(joined, ancestors):
            withdrawn |= discovery_withdraw(joined, "")
    return existed or withdrawn
