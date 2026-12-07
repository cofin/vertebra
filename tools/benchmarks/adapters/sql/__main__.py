"""Module entrypoint for `python -m tools.benchmarks.adapters.sql`."""

from __future__ import annotations

from tools.benchmarks.adapters.sql.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
