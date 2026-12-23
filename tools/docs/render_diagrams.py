"""Generate light and dark themed architecture SVG diagrams for Zensical documentation."""

import argparse
import html
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

__all__ = (
    "DARK_PALETTE",
    "DIAGRAM_SPECS",
    "LIGHT_PALETTE",
    "DiagramPalette",
    "main",
    "render_all_diagrams",
    "render_circuit_breaker",
    "render_runtime_architecture",
    "render_shm_broker",
)

SANS_FONT = "Inter, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif"


@dataclass(frozen=True)
class DiagramPalette:
    """Color tokens aligned with Vertebra's light and dark documentation themes."""

    name: str
    group_bg: str
    group_border: str
    card_bg: str
    card_border: str
    text: str
    muted: str
    arrow: str
    blue_bg: str
    blue_border: str
    blue_text: str
    gold_bg: str
    gold_border: str
    gold_text: str
    green_bg: str
    green_border: str
    green_text: str
    rose_bg: str
    rose_border: str
    rose_text: str
    pill_bg: str
    pill_border: str


LIGHT_PALETTE = DiagramPalette(
    name="light",
    group_bg="#f8fafc",
    group_border="#cbd5e1",
    card_bg="#ffffff",
    card_border="#cbd5e1",
    text="#0f172a",
    muted="#475569",
    arrow="#475569",
    blue_bg="#eff6ff",
    blue_border="#60a5fa",
    blue_text="#1d4ed8",
    gold_bg="#fffbeb",
    gold_border="#fbbf24",
    gold_text="#b45309",
    green_bg="#f0fdf4",
    green_border="#4ade80",
    green_text="#15803d",
    rose_bg="#fff1f2",
    rose_border="#fb7185",
    rose_text="#be123c",
    pill_bg="#f1f5f9",
    pill_border="#cbd5e1",
)

DARK_PALETTE = DiagramPalette(
    name="dark",
    group_bg="#111827",
    group_border="#334155",
    card_bg="#1e293b",
    card_border="#334155",
    text="#f1f5f9",
    muted="#94a3b8",
    arrow="#94a3b8",
    blue_bg="#172554",
    blue_border="#3b82f6",
    blue_text="#93c5fd",
    gold_bg="#27200d",
    gold_border="#d97706",
    gold_text="#edb641",
    green_bg="#052e16",
    green_border="#22c55e",
    green_text="#86efac",
    rose_bg="#2f1119",
    rose_border="#f43f5e",
    rose_text="#fda4af",
    pill_bg="#1e293b",
    pill_border="#334155",
)


def _esc(value: str) -> str:
    """Escape text for safe inclusion in SVG elements."""
    return html.escape(value, quote=True)


def _svg_header(width: int, height: int, title: str, p: DiagramPalette) -> list[str]:
    """Return opening SVG markup, title, shared styles, and arrow marker."""
    return [
        (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
            f'width="{width}" height="{height}" role="img" aria-label="{_esc(title)}">'
        ),
        f"  <title>{_esc(title)}</title>",
        "  <defs>",
        _arrow_marker("arrow-muted", p.arrow),
        "  </defs>",
        "  <style>",
        f"    .sans {{ font-family: {SANS_FONT}; }}",
        "    .title { font-size: 13.5px; font-weight: 600; }",
        "    .title-lg { font-size: 14.5px; font-weight: 600; }",
        "    .sub { font-size: 11px; font-weight: 400; }",
        "    .kicker { font-size: 11px; font-weight: 700; letter-spacing: 0.06em; }",
        "    .label { font-size: 11px; font-weight: 500; }",
        "  </style>",
    ]


def _arrow_marker(marker_id: str, color: str) -> str:
    """Render a crisp filled triangular arrowhead marker."""
    return (
        f'    <marker id="{marker_id}" viewBox="0 0 10 10" refX="8" refY="5" '
        f'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        f'<path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="{color}"/></marker>'
    )


def _group_box(
    x: int,
    y: int,
    w: int,
    h: int,
    kicker: str,
    note: str,
    p: DiagramPalette,
    *,
    border: str | None = None,
    kicker_color: str | None = None,
) -> list[str]:
    """Render a dashed container box representing a process or boundary."""
    stroke = border or p.group_border
    k_color = kicker_color or p.muted
    lines = [
        (
            f'  <rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" '
            f'fill="{p.group_bg}" stroke="{stroke}" stroke-width="1.25" stroke-dasharray="5 4"/>'
        ),
        f'  <text x="{x + 20}" y="{y + 22}" class="sans kicker" fill="{k_color}">{_esc(kicker)}</text>',
    ]
    if note:
        lines.append(
            f'  <text x="{x + w - 20}" y="{y + 22}" text-anchor="end" '
            f'class="sans sub" fill="{p.muted}">{_esc(note)}</text>'
        )
    return lines


def _card(
    x: int,
    y: int,
    w: int,
    h: int,
    title: str,
    subtitle: str,
    p: DiagramPalette,
    *,
    bg: str | None = None,
    border: str | None = None,
    title_color: str | None = None,
    large: bool = False,
) -> list[str]:
    """Render a rounded component card with centered text."""
    fill = bg or p.card_bg
    stroke = border or p.card_border
    t_color = title_color or p.text
    cx = x + w / 2
    t_cls = "sans title-lg" if large else "sans title"
    lines = [
        (
            f'  <rect x="{x}" y="{y}" width="{w}" height="{h}" rx="9" '
            f'fill="{fill}" stroke="{stroke}" stroke-width="1.25"/>'
        ),
    ]
    if subtitle:
        cy = y + h / 2
        ty = cy - 5.0
        sy = cy + 15.0
        lines.extend(
            [
                (
                    f'  <text x="{cx:.1f}" y="{ty:.1f}" text-anchor="middle" class="{t_cls}" '
                    f'fill="{t_color}">{_esc(title)}</text>'
                ),
                (
                    f'  <text x="{cx:.1f}" y="{sy:.1f}" text-anchor="middle" class="sans sub" '
                    f'fill="{p.muted}">{_esc(subtitle)}</text>'
                ),
            ]
        )
    else:
        ty = y + h / 2 + 4.5
        lines.append(
            f'  <text x="{cx:.1f}" y="{ty:.1f}" text-anchor="middle" class="{t_cls}" '
            f'fill="{t_color}">{_esc(title)}</text>'
        )
    return lines


def _arrow(
    d: str,
    p: DiagramPalette,
    *,
    width: float = 1.6,
    dashed: bool = False,
    bidirectional: bool = False,
) -> str:
    """Render an SVG path connector with directional arrowheads."""
    dash_attr = ' stroke-dasharray="5 4"' if dashed else ""
    start_attr = ' marker-start="url(#arrow-muted)"' if bidirectional else ""
    return (
        f'  <path d="{d}" fill="none" stroke="{p.arrow}" stroke-width="{width}" '
        f'stroke-linecap="round" stroke-linejoin="round"{dash_attr}{start_attr} '
        f'marker-end="url(#arrow-muted)"/>'
    )


def _pill(
    cx: float,
    cy: float,
    text: str,
    p: DiagramPalette,
    *,
    color: str | None = None,
    bg: str | None = None,
    border: str | None = None,
) -> list[str]:
    """Render a compact pill label centered at (cx, cy)."""
    w = max(56, len(text) * 6.4 + 18)
    h = 22
    x = cx - w / 2
    y = cy - h / 2
    fill = bg or p.pill_bg
    stroke = border or p.pill_border
    fg = color or p.muted
    return [
        (
            f'  <rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h}" rx="11" '
            f'fill="{fill}" stroke="{stroke}" stroke-width="1"/>'
        ),
        (
            f'  <text x="{cx:.1f}" y="{cy + 3.8:.1f}" text-anchor="middle" '
            f'class="sans label" fill="{fg}">{_esc(text)}</text>'
        ),
    ]


def render_runtime_architecture(p: DiagramPalette) -> str:
    """Render the embedded and shared-memory worker modes diagram."""
    lines = _svg_header(860, 224, "Worker modes", p)

    lines.extend(
        _group_box(
            20,
            18,
            320,
            188,
            "EMBEDDED",
            "One process",
            p,
            border=p.blue_border,
            kicker_color=p.blue_text,
        )
    )
    lines.extend(
        _card(
            40,
            90,
            116,
            64,
            "HTTP server",
            "",
            p,
            bg=p.blue_bg,
            border=p.blue_border,
            title_color=p.blue_text,
        )
    )
    lines.append(_arrow("M 160 122 L 200 122", p, bidirectional=True))
    lines.extend(_card(204, 90, 116, 64, "Python app", "", p))

    lines.extend(
        _group_box(
            364,
            18,
            476,
            188,
            "SHARED MEMORY",
            "One server, N workers",
            p,
            border=p.gold_border,
            kicker_color=p.gold_text,
        )
    )
    lines.extend(
        _card(
            384,
            90,
            116,
            64,
            "HTTP server",
            "",
            p,
            bg=p.blue_bg,
            border=p.blue_border,
            title_color=p.blue_text,
        )
    )
    lines.append(_arrow("M 504 122 L 544 122", p, bidirectional=True))
    lines.extend(
        _card(
            548,
            90,
            120,
            64,
            "Ring buffers",
            "",
            p,
            bg=p.gold_bg,
            border=p.gold_border,
            title_color=p.gold_text,
        )
    )
    lines.append(_arrow("M 672 108 L 690 108 L 690 86 L 708 86", p, bidirectional=True))
    lines.append(_arrow("M 672 136 L 690 136 L 690 158 L 708 158", p, bidirectional=True))
    lines.extend(_card(712, 60, 108, 52, "Worker 1", "", p))
    lines.extend(_card(712, 132, 108, 52, "Worker N", "", p))

    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def render_circuit_breaker(p: DiagramPalette) -> str:
    """Render the circuit breaker state machine diagram."""
    lines = _svg_header(860, 272, "Circuit breaker lifecycle", p)

    lines.append(f'  <circle cx="24" cy="136" r="5" fill="{p.arrow}"/>')
    lines.append(_arrow("M 29 136 L 58 136", p))

    lines.extend(
        _card(
            62,
            96,
            210,
            80,
            "Closed",
            "Normal traffic",
            p,
            bg=p.green_bg,
            border=p.green_border,
            title_color=p.green_text,
            large=True,
        )
    )
    lines.extend(
        _card(
            344,
            96,
            210,
            80,
            "Open",
            "Returns 429",
            p,
            bg=p.rose_bg,
            border=p.rose_border,
            title_color=p.rose_text,
            large=True,
        )
    )
    lines.extend(
        _card(
            626,
            96,
            210,
            80,
            "Half-open",
            "Lets probes through",
            p,
            bg=p.gold_bg,
            border=p.gold_border,
            title_color=p.gold_text,
            large=True,
        )
    )

    lines.append(_arrow("M 272 136 L 340 136", p))
    lines.append(f'  <text x="308" y="114" text-anchor="middle" class="sans label" fill="{p.text}">error rate</text>')
    lines.append(f'  <text x="308" y="128" text-anchor="middle" class="sans label" fill="{p.text}">over limit</text>')

    lines.append(_arrow("M 554 136 L 622 136", p))
    lines.append(f'  <text x="590" y="114" text-anchor="middle" class="sans label" fill="{p.text}">window</text>')
    lines.append(f'  <text x="590" y="128" text-anchor="middle" class="sans label" fill="{p.text}">elapsed</text>')

    lines.append(
        _arrow(
            "M 731 96 L 731 44 Q 731 32 719 32 L 179 32 Q 167 32 167 44 L 167 92",
            p,
        )
    )
    lines.extend(_pill(449, 32, "probes succeed", p, color=p.green_text, bg=p.green_bg, border=p.green_border))

    lines.append(
        _arrow(
            "M 731 176 L 731 224 Q 731 236 719 236 L 461 236 Q 449 236 449 224 L 449 180",
            p,
        )
    )
    lines.extend(_pill(590, 236, "probe gets 5xx", p, color=p.rose_text, bg=p.rose_bg, border=p.rose_border))

    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def render_shm_broker(p: DiagramPalette) -> str:
    """Render the shared-memory lease table coordinating per-worker connections."""
    lines = _svg_header(860, 212, "Shared-memory connection broker", p)

    lines.extend(
        _group_box(
            30,
            18,
            232,
            176,
            "SHARED MEMORY",
            "",
            p,
            border=p.gold_border,
            kicker_color=p.gold_text,
        )
    )
    lines.extend(
        _card(
            50,
            54,
            192,
            120,
            "Lease table",
            "Caps total connections",
            p,
            bg=p.gold_bg,
            border=p.gold_border,
            title_color=p.gold_text,
            large=True,
        )
    )

    lines.extend(_card(354, 54, 164, 50, "Worker 1", "", p))
    lines.extend(_card(354, 124, 164, 50, "Worker N", "", p))

    lines.append(_arrow("M 354 79 L 246 79", p, dashed=True))
    lines.append(_arrow("M 354 149 L 246 149", p, dashed=True))
    lines.append(f'  <text x="308" y="118" text-anchor="middle" class="sans label" fill="{p.muted}">lease</text>')

    lines.extend(
        _card(
            648,
            54,
            182,
            120,
            "Database",
            "",
            p,
            bg=p.green_bg,
            border=p.green_border,
            title_color=p.green_text,
            large=True,
        )
    )

    lines.append(_arrow("M 518 79 L 644 79", p))
    lines.append(_arrow("M 518 149 L 644 149", p))
    lines.append(
        f'  <text x="583" y="118" text-anchor="middle" class="sans label" fill="{p.muted}">own connections</text>'
    )

    lines.append("</svg>")
    return "\n".join(lines) + "\n"


DIAGRAM_SPECS: tuple[tuple[str, Callable[[DiagramPalette], str]], ...] = (
    ("runtime-architecture", render_runtime_architecture),
    ("circuit-breaker", render_circuit_breaker),
    ("shm-broker", render_shm_broker),
)


def render_all_diagrams(output_dir: Path, *, check: bool = False) -> list[str]:
    """Write or verify all light and dark SVG diagram files under output_dir."""
    drift: list[str] = []
    if not check:
        output_dir.mkdir(parents=True, exist_ok=True)

    for stem, renderer in DIAGRAM_SPECS:
        for palette in (LIGHT_PALETTE, DARK_PALETTE):
            target = output_dir / f"{stem}-{palette.name}.svg"
            expected = renderer(palette)
            if check:
                if not target.is_file() or target.read_text(encoding="utf-8") != expected:
                    drift.append(target.as_posix())
            else:
                target.write_text(expected, encoding="utf-8")
    return drift


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for generating or checking documentation SVG diagrams."""
    parser = argparse.ArgumentParser(description="Generate or verify Vertebra documentation SVG diagrams.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("docs/assets/diagrams"),
        help="Destination directory for rendered light and dark SVGs.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Fail if generated SVG diagrams differ from committed files.",
    )
    args = parser.parse_args(argv)

    drift = render_all_diagrams(args.output_dir, check=args.check)
    if args.check:
        if drift:
            sys.stderr.write("Diagram SVGs are out of date:\n")
            for item in drift:
                sys.stderr.write(f"  - {item}\n")
            sys.stderr.write("Run 'uv run --no-sync python -m tools.docs.render_diagrams' to regenerate.\n")
            return 1
        sys.stdout.write("Documentation SVG diagrams are up to date.\n")
        return 0

    sys.stdout.write(f"Generated {len(DIAGRAM_SPECS) * 2} SVG diagrams in {args.output_dir}.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
