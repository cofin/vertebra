"""Unit tests for benchmark Docker fixture builders and storage configs."""

import shutil
import types
from pathlib import Path
from typing import Any, Literal

import pytest
import tools.benchmarks.fixtures as fixtures_mod
from pytest_databases.docker.floci import FLOCI_HEALTH_PATHS
from tools.benchmarks.apps._data_backend import load_backend_config
from tools.benchmarks.fixtures import (
    FIXTURE_SPECS,
    STORAGE_LOCAL_BACKENDS,
    ContainerFixtureSpec,
    FixtureLauncher,
    _bootstrap_spanner_emulator,
    _ensure_rustfs_bucket,
    _wait_for_bigquery_emulator,
    build_docker_run_command,
    build_storage_config,
    get_fixture_spec,
)


def test_fixture_specs_forbid_minio_and_include_rustfs_floci_azurite() -> None:
    """Verify zero MinIO references across FIXTURE_SPECS and expected storage plugin modules."""
    for key, spec in FIXTURE_SPECS.items():
        assert "minio" not in key.lower()
        assert "minio" not in spec.name.lower()
        assert "minio" not in spec.image.lower()
        assert "minio" not in spec.plugin_module.lower()

    with pytest.raises(ValueError, match="MinIO is forbidden"):
        get_fixture_spec("minio")

    with pytest.raises(ValueError, match="MinIO is forbidden"):
        build_storage_config("minio")

    with pytest.raises(ValueError, match="MinIO"):
        load_backend_config({"VTB_BENCH_STORAGE_BACKEND": "minio"})

    minio_spec = ContainerFixtureSpec(
        name="minio",
        category="storage",
        plugin_module="pytest_databases.docker.minio",
        image="minio/minio:latest",
        container_port=9000,
    )
    with pytest.raises(ValueError, match="MinIO is forbidden"):
        build_docker_run_command(minio_spec, host_port=19000, container_name="forbidden")

    expected_storage_plugins = {
        "rustfs": "pytest_databases.docker.rustfs",
        "floci_aws": "pytest_databases.docker.floci",
        "floci_gcp": "pytest_databases.docker.floci",
        "floci_azure": "pytest_databases.docker.floci",
        "floci_oci": "pytest_databases.docker.floci",
        "azurite": "pytest_databases.docker.azure_blob",
    }
    for name, expected_plugin in expected_storage_plugins.items():
        spec = get_fixture_spec(name)
        assert spec.plugin_module == expected_plugin
        assert spec.category == "storage"

    assert STORAGE_LOCAL_BACKENDS == ("local", "memory")


@pytest.mark.parametrize(
    ("fixture_name", "expected_fragments"),
    [
        ("postgres", ("--tmpfs", "/var/lib/postgresql/data:rw,noexec,nosuid", "--shm-size", "128m")),
        ("mysql", ("--tmpfs", "/var/lib/mysql:rw,noexec,nosuid")),
        ("mariadb", ("--tmpfs", "/var/lib/mysql:rw,noexec,nosuid")),
        ("oracle", ("--memory", "4g")),
        ("mssql", ("--memory", "3g")),
        ("rustfs", ("--tmpfs", "/data:rw,noexec,nosuid,mode=1777")),
        ("azurite", ("--inMemoryPersistence",)),
    ],
)
def test_docker_run_command_emits_tmpfs_memory_and_shm_size(
    fixture_name: str,
    expected_fragments: tuple[str, ...],
) -> None:
    """Verify build_docker_run_command emits tmpfs, memory, shm-size, and in-memory flags."""
    spec = get_fixture_spec(fixture_name)
    cmd = build_docker_run_command(
        spec,
        host_port=25000,
        container_name=f"bench-{fixture_name}",
        extra_env={"BENCH_EXTRA": "1"},
    )
    assert cmd[:6] == ["docker", "run", "-d", "--rm", "--name", f"bench-{fixture_name}"]
    assert f"127.0.0.1:25000:{spec.container_port}" in cmd
    assert "BENCH_EXTRA=1" in cmd
    for fragment in expected_fragments:
        assert fragment in cmd


@pytest.mark.parametrize(
    ("backend", "expected_subset"),
    [
        ("rustfs", {"bucket": "vertebra-bench", "region": "us-east-1", "allow_http": True}),
        ("floci_aws", {"bucket": "vertebra-bench", "region": "us-east-1", "allow_http": True}),
        ("floci_s3", {"bucket": "vertebra-bench", "region": "us-east-1", "allow_http": True}),
        ("floci_r2", {"bucket": "vertebra-bench", "account_id": "testaccount", "allow_http": True}),
        ("r2", {"bucket": "vertebra-bench", "account_id": "testaccount", "allow_http": True}),
        ("floci_gcp", {"bucket": "vertebra-bench", "service_account_email": "test@vertebra.iam.gserviceaccount.com"}),
        ("floci_azure", {"container": "vertebra-bench", "account": "devstoreaccount1", "use_emulator": True}),
        ("floci_oci", {"bucket": "vertebra-bench", "namespace": "testns", "region": "us-ashburn-1"}),
        ("azurite", {"container": "vertebra-bench", "account": "devstoreaccount1", "use_emulator": True}),
        ("memory", {"namespace": "vertebra-bench"}),
    ],
)
def test_build_storage_config_covers_all_cloud_and_local_backends(
    backend: str,
    expected_subset: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Verify build_storage_config returns normalized kwargs for all cloud and local backends."""
    config = build_storage_config(backend)
    for key, value in expected_subset.items():
        assert config[key] == value

    local_cfg = build_storage_config("local", root_dir=tmp_path)
    assert local_cfg == {"root": str(tmp_path)}

    with pytest.raises(ValueError, match="root_dir is required for local storage backend"):
        build_storage_config("local", root_dir=None)


@pytest.mark.parametrize(
    ("fixture_name", "plugin_module", "container_port", "extra_ports"),
    [
        ("spanner", "pytest_databases.docker.spanner", 9010, (9020,)),
        ("bigquery", "pytest_databases.docker.bigquery", 9050, ()),
    ],
)
def test_cloud_emulator_fixtures_publish_every_required_port(
    fixture_name: str,
    plugin_module: str,
    container_port: int,
    extra_ports: tuple[int, ...],
) -> None:
    """Verify Spanner and BigQuery emulator specs map their primary and secondary ports to loopback."""
    spec = get_fixture_spec(fixture_name)
    assert spec.category == "sql"
    assert spec.plugin_module == plugin_module
    assert spec.container_port == container_port
    assert spec.extra_container_ports == extra_ports

    extra_host_ports = {port: 26000 + index for index, port in enumerate(extra_ports)}
    cmd = build_docker_run_command(
        spec,
        host_port=25000,
        container_name=f"bench-{fixture_name}",
        extra_host_ports=extra_host_ports,
    )
    published = [cmd[index + 1] for index, token in enumerate(cmd) if token == "-p"]
    assert published == [
        f"127.0.0.1:25000:{container_port}",
        *(f"127.0.0.1:{host}:{port}" for port, host in extra_host_ports.items()),
    ]
    assert cmd.index(spec.image) > max(index for index, token in enumerate(cmd) if token == "-p")


def test_fixture_launcher_fails_loud_without_docker(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify FixtureLauncher.start() raises RuntimeError when docker is absent from PATH."""
    monkeypatch.setattr(shutil, "which", lambda _cmd: None)
    launcher = FixtureLauncher(get_fixture_spec("rustfs"))
    with pytest.raises(RuntimeError, match="docker executable not found on PATH"):
        launcher.start()


@pytest.mark.parametrize(
    ("helper", "call_args", "module_name", "missing_symbol"),
    [
        (
            _ensure_rustfs_bucket,
            ("http://127.0.0.1:9000",),
            "pytest_databases.helpers",
            "create_s3_bucket",
        ),
        (
            _bootstrap_spanner_emulator,
            (9020,),
            "pytest_databases.docker.spanner",
            "bootstrap_spanner_emulator",
        ),
        (
            _wait_for_bigquery_emulator,
            (9050, 0.1),
            "pytest_databases.docker.bigquery",
            "query_bigquery_emulator",
        ),
    ],
)
def test_optional_fixture_helpers_raise_attribute_error_when_symbol_missing(
    monkeypatch: pytest.MonkeyPatch,
    helper: Any,
    call_args: tuple[Any, ...],
    module_name: str,
    missing_symbol: str,
) -> None:
    """Verify direct attribute access after import_optional raises AttributeError when an upstream symbol is absent."""
    empty_mod = types.ModuleType(module_name)
    monkeypatch.setattr(fixtures_mod, "import_optional", lambda name: empty_mod if name == module_name else None)
    with pytest.raises(AttributeError, match=missing_symbol):
        helper(*call_args)


def test_optional_fixture_helpers_resolve_present_symbols_and_handle_missing_package(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify fixture helpers invoke exported symbols directly and handle absent pytest_databases modules."""
    calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def _record(label: str) -> Any:
        def _fn(*args: Any, **kwargs: Any) -> None:
            calls.append((label, args, kwargs))

        return _fn

    stub_modules = {
        "pytest_databases.helpers": types.SimpleNamespace(create_s3_bucket=_record("rustfs")),
        "pytest_databases.docker.spanner": types.SimpleNamespace(bootstrap_spanner_emulator=_record("spanner")),
        "pytest_databases.docker.bigquery": types.SimpleNamespace(query_bigquery_emulator=_record("bigquery")),
    }
    monkeypatch.setattr(fixtures_mod, "import_optional", stub_modules.get)

    _ensure_rustfs_bucket("http://127.0.0.1:9000", bucket="bench-bucket")
    _bootstrap_spanner_emulator(9020)
    _wait_for_bigquery_emulator(9050, 0.5)

    assert [label for label, _, _ in calls] == ["rustfs", "spanner", "bigquery"]

    monkeypatch.setattr(fixtures_mod, "import_optional", lambda _name: None)
    _ensure_rustfs_bucket("http://127.0.0.1:9000")
    with pytest.raises(RuntimeError, match="pytest-databases"):
        _bootstrap_spanner_emulator(9020)
    with pytest.raises(RuntimeError, match="pytest-databases"):
        _wait_for_bigquery_emulator(9050, 0.1)


@pytest.mark.parametrize(
    ("fixture_name", "cloud_key"),
    [
        ("floci_aws", "aws"),
        ("floci_gcp", "gcp"),
        ("floci_azure", "azure"),
        ("floci_oci", "oci"),
    ],
)
def test_floci_health_paths_match_pytest_databases(
    fixture_name: str,
    cloud_key: Literal["aws", "azure", "gcp", "oci"],
) -> None:
    """Verify Floci benchmark fixture health paths stay aligned with pytest_databases."""
    spec = get_fixture_spec(fixture_name)
    assert spec.health_path == FLOCI_HEALTH_PATHS[cloud_key]
