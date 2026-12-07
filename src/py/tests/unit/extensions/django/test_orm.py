"""Unit tests for Django Spanner database backend and shared multi-framework driver provider."""

from __future__ import annotations

import sys

import pytest
from django.db.backends.base.base import BaseDatabaseWrapper

from vertebra.db import DatabaseRegistry, provide_driver
from vertebra.db.adapters.bigquery import BigQueryConfig
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver
from vertebra.extensions.django.db.backends.spanner.base import (
    DatabaseWrapper as SpannerDjangoDatabaseWrapper,
)
from vertebra.extensions.fastapi import provide_driver as fastapi_provide_driver
from vertebra.extensions.flask import provide_driver as flask_provide_driver
from vertebra.extensions.litestar import provide_driver as litestar_provide_driver
from vertebra.extensions.starlette import provide_driver as starlette_provide_driver
from vertebra.typing import MissingDependencyError, reset_dependency_cache


def test_django_backends_and_shared_provider_fingerprinting(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Django Spanner DatabaseWrapper and multi-framework provider sharing."""
    registry = DatabaseRegistry(broker=DatabaseRegistry.default_broker())

    monkeypatch.setitem(sys.modules, "django_spanner", None)
    monkeypatch.setitem(sys.modules, "django_spanner.base", None)
    reset_dependency_cache("django_spanner.base")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            SpannerDjangoDatabaseWrapper(
                {
                    "PROJECT": "core-proj",
                    "INSTANCE": "prod-inst",
                    "NAME": "ledger-db",
                    "DIALECT": "POSTGRESQL",
                }
            )
        assert "django-google-spanner" in str(exc_info.value)
        assert "django-google-spanner" in exc_info.value.hint
    finally:
        reset_dependency_cache("django_spanner.base")

    monkeypatch.setattr(
        "vertebra.extensions.django.db.backends.spanner.base.ensure_module",
        lambda *args, **kwargs: None,
    )
    spanner_wrapper = SpannerDjangoDatabaseWrapper(
        {
            "PROJECT": "core-proj",
            "INSTANCE": "prod-inst",
            "NAME": "ledger-db",
            "DIALECT": "POSTGRESQL",
        }
    )
    assert isinstance(spanner_wrapper, BaseDatabaseWrapper)
    assert spanner_wrapper.vendor == "spanner"
    assert spanner_wrapper.display_name == "Cloud Spanner (Vertebra)"
    assert spanner_wrapper.driver_scheme == "spanner"
    assert spanner_wrapper.Database.paramstyle == "named"
    conn_params = spanner_wrapper.get_connection_params()
    cfg = conn_params["config"]
    assert cfg.project_id == "core-proj"
    assert cfg.instance_id == "prod-inst"
    assert cfg.database_id == "ledger-db"
    assert cfg.dialect == "spangres"
    conn = spanner_wrapper.get_new_connection(conn_params)
    assert isinstance(conn.driver, SyncSpannerDriver)

    bq_cfg = BigQueryConfig(
        project_id="analytics-proj",
        dataset_id="analytics_ds",
        rest_endpoint="http://localhost:9050",
    )
    sp_cfg = SpannerConfig(
        project_id="core-proj",
        instance_id="prod-inst",
        database_id="ledger-db",
        endpoint="http://localhost:9010",
    )

    d1 = provide_driver(bq_cfg, sync=True, registry=registry)
    d2 = litestar_provide_driver(bq_cfg, sync=True, registry=registry)
    d3 = fastapi_provide_driver(bq_cfg, sync=True, registry=registry)
    d4 = starlette_provide_driver(bq_cfg, sync=True, registry=registry)
    d5 = flask_provide_driver(bq_cfg, sync=True, registry=registry)
    assert d1 is d2 is d3 is d4 is d5

    s1 = provide_driver(sp_cfg, sync=True, registry=registry)
    s2 = litestar_provide_driver(sp_cfg, sync=True, registry=registry)
    s3 = fastapi_provide_driver(sp_cfg, sync=True, registry=registry)
    s4 = starlette_provide_driver(sp_cfg, sync=True, registry=registry)
    s5 = flask_provide_driver(sp_cfg, sync=True, registry=registry)
    assert s1 is s2 is s3 is s4 is s5
