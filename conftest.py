"""Load the conformance controller before xdist starts worker collection."""

pytest_plugins = ("tests.integration.conformance_plugin",)
