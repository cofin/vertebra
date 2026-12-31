"""Tests for native npm dependency installation orchestration in vertebra.build.npm."""

import base64
import hashlib
import io
import tarfile
from pathlib import Path

import pytest

from vertebra.build import JsConfig, collect_js_dependencies, install_js_dependencies
from vertebra.utils.serializers import decode_json, encode_json


def _make_npm_tarball(files: dict[str, bytes]) -> tuple[bytes, str]:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for rel_path, content in files.items():
            info = tarfile.TarInfo(name=rel_path)
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
    data = buf.getvalue()
    sri = "sha512-" + base64.b64encode(hashlib.sha512(data).digest()).decode("ascii")
    return data, sri


def test_collect_js_dependencies_merges_package_json_and_pyproject(tmp_path: Path) -> None:
    """Verify [tool.vertebra.js] overrides package.json and filters local @vertebra/client."""
    (tmp_path / "package.json").write_text(
        encode_json(
            {
                "dependencies": {
                    "tiny-math": "^1.0.0",
                    "override-me": "^1.0.0",
                    "@vertebra/client": "file:.vertebra/client",
                },
                "devDependencies": {"dev-tool": "^2.0.0"},
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "pyproject.toml").write_text(
        """\
[tool.vertebra.js]
dependencies = ["override-me@^3.0.0", "@scope/pkg@^0.5.0"]
dev-dependencies = ["extra-dev@^4.0.0"]
""",
        encoding="utf-8",
    )

    deps, dev_deps = collect_js_dependencies(tmp_path)
    assert deps == {
        "tiny-math": "^1.0.0",
        "override-me": "^3.0.0",
        "@scope/pkg": "^0.5.0",
    }
    assert dev_deps == {
        "dev-tool": "^2.0.0",
        "extra-dev": "^4.0.0",
    }


def test_install_js_dependencies_zero_dep_fast_path(tmp_path: Path) -> None:
    """Zero-dependency projects sync import_map.json and @vertebra/client even with frozen=True, offline=True."""
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "zero-dep"\n', encoding="utf-8")

    result = install_js_dependencies(tmp_path, frozen=True, offline=True)
    assert result is None
    import_map_path = tmp_path / ".vertebra" / "import_map.json"
    assert import_map_path.is_file()
    decoded = decode_json(import_map_path.read_text(encoding="utf-8"))
    assert "@vertebra/client" in decoded["imports"]
    assert not (tmp_path / "vertebra-js.lock").exists()


def test_install_js_dependencies_native_offline_frozen_install_and_import_map_sync(tmp_path: Path) -> None:
    """Native npm install unpacks SRI-verified cached tarballs offline, updates import_map, and enforces frozen lockfiles."""
    pytest.importorskip("vertebra.build._native")

    pkg_tarball, pkg_sri = _make_npm_tarball(
        {
            "package/package.json": encode_json({"name": "mini-add", "version": "1.2.3", "main": "index.js"}).encode(),
            "package/index.js": b"export const add = (a, b) => a + b;\n",
        }
    )

    project = tmp_path / "app"
    project.mkdir()
    cache_dir = tmp_path / "npm-cache"
    cache_key = hashlib.sha256(pkg_sri.encode("utf-8")).hexdigest()
    cached_tgz = cache_dir / "npm" / f"{cache_key}.tgz"
    cached_tgz.parent.mkdir(parents=True)
    cached_tgz.write_bytes(pkg_tarball)

    (project / "pyproject.toml").write_text(
        """\
[tool.vertebra.js]
dependencies = ["mini-add@^1.0.0"]
""",
        encoding="utf-8",
    )
    (project / "vertebra-js.lock").write_text(
        encode_json(
            {
                "lockfileVersion": 1,
                "packages": {
                    "mini-add": {
                        "version": "1.2.3",
                        "resolved": "https://registry.npmjs.org/mini-add/-/mini-add-1.2.3.tgz",
                        "integrity": pkg_sri,
                        "dependencies": {},
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    result = install_js_dependencies(
        project,
        frozen=True,
        offline=True,
        cache_dir=cache_dir,
    )
    assert result is not None
    assert len(result.packages) == 1
    assert result.packages[0].name == "mini-add"
    assert result.packages[0].version == "1.2.3"
    assert result.from_cache_count == 1
    assert result.downloaded_count == 0
    assert (project / "node_modules" / "mini-add" / "index.js").read_text(encoding="utf-8") == (
        "export const add = (a, b) => a + b;\n"
    )
    import_map = decode_json((project / ".vertebra" / "import_map.json").read_text(encoding="utf-8"))
    assert import_map["imports"]["mini-add"] == "npm:mini-add@^1.0.0"
    assert "@vertebra/client" in import_map["imports"]

    (project / "pyproject.toml").write_text(
        """\
[tool.vertebra.js]
dependencies = ["mini-add@^2.0.0"]
""",
        encoding="utf-8",
    )
    with pytest.raises(RuntimeError):
        install_js_dependencies(project, frozen=True, offline=True, cache_dir=cache_dir)


def test_collect_js_dependencies_reads_frontend_root_package_json(tmp_path: Path) -> None:
    """Verify collect_js_dependencies reads package.json from frontend_root rather than project_dir."""
    frontend = tmp_path / "frontend"
    frontend.mkdir()
    (tmp_path / "pyproject.toml").write_text(
        """\
[tool.vertebra]
frontend_root = "frontend"

[tool.vertebra.js]
dependencies = ["override-pkg@^2.0.0"]
dev-dependencies = ["py-dev@^1.5.0"]
""",
        encoding="utf-8",
    )
    (tmp_path / "package.json").write_text(
        encode_json({"dependencies": {"root-only": "^9.0.0"}}),
        encoding="utf-8",
    )
    (frontend / "package.json").write_text(
        encode_json(
            {
                "dependencies": {
                    "fe-lib": "^1.0.0",
                    "override-pkg": "^1.0.0",
                    "@vertebra/client": "file:../.vertebra/client",
                },
                "devDependencies": {"fe-dev": "^3.0.0"},
            }
        ),
        encoding="utf-8",
    )

    deps, dev_deps = collect_js_dependencies(tmp_path)
    assert deps == {"fe-lib": "^1.0.0", "override-pkg": "^2.0.0"}
    assert dev_deps == {"fe-dev": "^3.0.0", "py-dev": "^1.5.0"}

    override_js = JsConfig(dependencies=("explicit-only@^4.0.0",))
    explicit_deps, explicit_dev = collect_js_dependencies(tmp_path, js_config=override_js)
    assert explicit_deps == {"fe-lib": "^1.0.0", "override-pkg": "^1.0.0", "explicit-only": "^4.0.0"}
    assert explicit_dev == {"fe-dev": "^3.0.0"}


def test_install_js_dependencies_frontend_root_zero_dep_and_offline_frozen(tmp_path: Path) -> None:
    """Verify frontend_root anchors lockfile/node_modules while keeping .vertebra at project_dir."""
    zero_project = tmp_path / "zero-fe"
    zero_project.mkdir()
    (zero_project / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    assert install_js_dependencies(zero_project, frozen=True, offline=True) is None
    assert (zero_project / ".vertebra" / "import_map.json").is_file()
    assert not (zero_project / "frontend" / ".vertebra").exists()

    pytest.importorskip("vertebra.build._native")

    pkg_tarball, pkg_sri = _make_npm_tarball(
        {
            "package/package.json": encode_json({"name": "mini-add", "version": "1.2.3", "main": "index.js"}).encode(),
            "package/index.js": b"export const add = (a, b) => a + b;\n",
        }
    )

    project = tmp_path / "app"
    frontend = project / "frontend"
    frontend.mkdir(parents=True)
    cache_dir = tmp_path / "npm-cache"
    cache_key = hashlib.sha256(pkg_sri.encode("utf-8")).hexdigest()
    cached_tgz = cache_dir / "npm" / f"{cache_key}.tgz"
    cached_tgz.parent.mkdir(parents=True)
    cached_tgz.write_bytes(pkg_tarball)

    (project / "pyproject.toml").write_text(
        '[tool.vertebra]\nfrontend_root = "frontend"\n',
        encoding="utf-8",
    )
    (frontend / "package.json").write_text(
        encode_json({"dependencies": {"mini-add": "^1.0.0"}}),
        encoding="utf-8",
    )
    (frontend / "vertebra-js.lock").write_text(
        encode_json(
            {
                "lockfileVersion": 1,
                "packages": {
                    "mini-add": {
                        "version": "1.2.3",
                        "resolved": "https://registry.npmjs.org/mini-add/-/mini-add-1.2.3.tgz",
                        "integrity": pkg_sri,
                        "dependencies": {},
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    result = install_js_dependencies(
        project,
        frozen=True,
        offline=True,
        cache_dir=cache_dir,
    )
    assert result is not None
    assert (frontend / "node_modules" / "mini-add" / "index.js").read_text(encoding="utf-8") == (
        "export const add = (a, b) => a + b;\n"
    )
    assert not (project / "node_modules").exists()
    assert not (frontend / ".vertebra").exists()
    import_map = decode_json((project / ".vertebra" / "import_map.json").read_text(encoding="utf-8"))
    assert import_map["imports"]["mini-add"] == "npm:mini-add@^1.0.0"
    assert "@vertebra/client" in import_map["imports"]


@pytest.mark.parametrize("kind", ["escaping", "symlink"])
def test_npm_rejects_invalid_frontend_root(tmp_path: Path, kind: str) -> None:
    """Verify escaping or symlinked frontend_root raises ValueError across npm entry points."""
    project = tmp_path / "proj"
    project.mkdir()
    if kind == "escaping":
        (project / "pyproject.toml").write_text(
            '[tool.vertebra]\nfrontend_root = "../outside"\n',
            encoding="utf-8",
        )
    else:
        outside = tmp_path / "outside"
        outside.mkdir()
        (project / "frontend").symlink_to(outside, target_is_directory=True)
        (project / "pyproject.toml").write_text(
            '[tool.vertebra]\nfrontend_root = "frontend"\n',
            encoding="utf-8",
        )

    with pytest.raises(ValueError):
        collect_js_dependencies(project)
    with pytest.raises(ValueError):
        install_js_dependencies(project, frozen=True, offline=True)
