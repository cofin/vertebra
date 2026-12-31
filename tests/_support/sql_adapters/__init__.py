"""Vendor-specific SQL adapter wire and client test-double modules.

Import concrete adapter submodules directly (for example,
``tests._support.sql_adapters.spanner``) so core-only and single-engine test
collection does not load unrelated adapter modules.
"""

__all__: tuple[str, ...] = ()
