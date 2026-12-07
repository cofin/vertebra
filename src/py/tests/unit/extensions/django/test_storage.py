"""Unit tests for DjangoStorage integrity digest forwarding."""

from __future__ import annotations

import hashlib

import pytest
from django.core.files.base import ContentFile

from vertebra.extensions.django import DjangoStorage
from vertebra.storage import SyncObjectStore
from vertebra.typing import IntegrityError

_RFC3720_DIGITS = b"123456789"
_RFC3720_DIGITS_CRC32C = "e3069283"


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("digest_attr", ["sha256", "crc32c", "md5"])
async def test_django_storage_forwards_content_digests(asynchronous: bool, digest_attr: str) -> None:
    """DjangoStorage forwards optional string sha256/crc32c/md5 attributes and ignores non-string attributes."""
    store = SyncObjectStore("memory://")
    storage = DjangoStorage(store=store, file_overwrite=True)
    payload = _RFC3720_DIGITS
    digests = {
        "sha256": hashlib.sha256(payload).hexdigest(),
        "crc32c": _RFC3720_DIGITS_CRC32C,
        "md5": hashlib.md5(payload).hexdigest(),
    }

    valid = ContentFile(payload, name="verified.bin")
    setattr(valid, digest_attr, digests[digest_attr])
    saved_name = await storage.asave("verified.bin", valid) if asynchronous else storage.save("verified.bin", valid)
    assert bytes(store.get(saved_name)) == payload

    callable_attr = ContentFile(payload, name="callable.bin")
    setattr(callable_attr, digest_attr, lambda: "callable-method-not-a-digest")
    callable_saved = (
        await storage.asave("callable.bin", callable_attr)
        if asynchronous
        else storage.save("callable.bin", callable_attr)
    )
    assert bytes(store.get(callable_saved)) == payload

    tampered = ContentFile(b"tampered-payload", name="verified.bin")
    setattr(tampered, digest_attr, digests[digest_attr])
    with pytest.raises(IntegrityError) as exc_info:
        if asynchronous:
            await storage.asave("verified.bin", tampered)
        else:
            storage.save("verified.bin", tampered)
    assert type(exc_info.value) is IntegrityError
    assert bytes(store.get(saved_name)) == payload
