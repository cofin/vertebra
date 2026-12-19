"""Unit tests for Inertia shared page routes, JSON ordering, hidden routes, and recursive props (t16)."""

from __future__ import annotations

import subprocess
import textwrap
from pathlib import Path

import msgspec

from vertebra.build.codegen.inertia import (
    extract_inertia_pages,
    generate_inertia_pages_json,
    render_page_props_ts,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.frontend.inertia import InertiaConfig, InertiaPlugin


class FolderNode(msgspec.Struct, frozen=True):
    """Recursive folder tree prop."""

    name: str
    children: list[FolderNode] = msgspec.field(default_factory=list)


class EditViewProps(msgspec.Struct, frozen=True, gc=False):
    """GET edit page props."""

    mode: str
    tree: FolderNode


class SubmitErrorProps(msgspec.Struct, frozen=True, gc=False):
    """POST validation error props sharing the same page component."""

    mode: str
    failed_field: str


def _find_tsc_bin() -> Path | None:
    repo_root = Path(__file__).resolve().parents[6]
    tsc_bin = repo_root / "src" / "ts" / "vertebra-client" / "node_modules" / ".bin" / "tsc"
    return tsc_bin if tsc_bin.exists() else None


def test_inertia_shared_page_routes_ordering_hidden_exclusion_and_recursion(tmp_path: Path) -> None:
    """Shared page routes retain all (component, method, path) triples sorted GET-first, exclude hidden routes, and compile union/recursive TS props."""
    plugin = InertiaPlugin(
        InertiaConfig(
            enabled=True,
            static_props={"appName": "Vertebra"},
            shared_page_prop_types={"tenant": str | None, "locale": str},
        )
    )
    app = Vertebra(plugins=[plugin])

    @app.post("/docs/b", name="docs.post_b", opt={"component": "Docs/Editor"})
    def submit_b() -> SubmitErrorProps:
        return SubmitErrorProps(mode="submit", failed_field="title")

    @app.get("/docs/z", name="docs.get_z", opt={"component": "Docs/Editor"})
    def show_z() -> EditViewProps:
        return EditViewProps(mode="edit", tree=FolderNode(name="root"))

    @app.get("/docs/a", name="docs.get_a", opt={"component": "Docs/Editor"})
    def show_a() -> str:
        return "scalar"

    @app.get("/hidden-flag", name="hidden.flag", include_in_schema=False, opt={"component": "HiddenFlag"})
    def hidden_flag() -> str:
        return "secret"

    @app.get("/hidden-opt", name="hidden.opt", opt={"component": "HiddenOpt", "exclude_from_schema": True})
    def hidden_opt() -> str:
        return "secret"

    pages = extract_inertia_pages(app)
    assert [(p.component, p.method, p.route_path) for p in pages] == [
        ("Docs/Editor", "GET", "/docs/a"),
        ("Docs/Editor", "GET", "/docs/z"),
        ("Docs/Editor", "POST", "/docs/b"),
    ]

    payload = generate_inertia_pages_json(app)
    assert list(payload["pages"]) == ["Docs/Editor"]
    assert [(r["component"], r["method"], r["route"]) for r in payload["routes"]] == [
        ("Docs/Editor", "GET", "/docs/a"),
        ("Docs/Editor", "GET", "/docs/z"),
        ("Docs/Editor", "POST", "/docs/b"),
    ]
    assert len(payload["pages"]["Docs/Editor"]["routes"]) == 3
    assert payload["sharedProps"]["tenant"] == {"optional": True, "type": "string | null"}
    assert payload["sharedProps"]["locale"] == {"optional": False, "type": "string"}

    ts_with_defaults = render_page_props_ts(
        pages,
        shared_props={"locale": ("string", False), "tenant": ("string | null", True)},
        include_default_auth=True,
        include_default_flash=True,
    )
    assert "export type FolderNode =" in ts_with_defaults
    assert "readonly children?: FolderNode[];" in ts_with_defaults
    assert "{ readonly content: string }" in ts_with_defaults
    assert "readonly auth?: AuthData;" in ts_with_defaults
    assert "readonly flash?: FlashMessages;" in ts_with_defaults

    ts_no_defaults = render_page_props_ts(
        pages,
        shared_props={"locale": ("string", False), "tenant": ("string | null", True)},
        include_default_auth=False,
        include_default_flash=False,
    )
    assert "interface AuthData" not in ts_no_defaults
    assert "readonly auth?:" not in ts_no_defaults
    assert "readonly flash?:" not in ts_no_defaults

    tsc_bin = _find_tsc_bin()
    if tsc_bin is not None:
        props_file = tmp_path / "page-props.ts"
        consumer_file = tmp_path / "consumer.ts"
        props_file.write_text(ts_with_defaults, encoding="utf-8")
        consumer_file.write_text(
            textwrap.dedent(
                """
                import type { FolderNode, PageProps } from "./page-props";

                const tree: FolderNode = { name: "root", children: [{ name: "child" }] };
                const p1: PageProps<"Docs/Editor"> = {
                  mode: "edit",
                  tree,
                  errors: {},
                  locale: "en",
                };
                const p2: PageProps<"Docs/Editor"> = {
                  mode: "submit",
                  failed_field: "title",
                  errors: {},
                  locale: "en",
                  tenant: null,
                };
                const p3: PageProps<"Docs/Editor"> = {
                  content: "scalar",
                  errors: {},
                  locale: "en",
                };
                void [p1, p2, p3];
                """
            ),
            encoding="utf-8",
        )
        proc = subprocess.run(
            [
                str(tsc_bin),
                "--noEmit",
                "--strict",
                "--target",
                "ES2022",
                "--module",
                "ESNext",
                str(props_file),
                str(consumer_file),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"tsc failed:\n{proc.stdout}\n{proc.stderr}"
