"""Type stubs for the vertebra.build._native native extension module."""

from types import TracebackType
from typing import Self, final

FREE_THREADED: bool
GIL_USED: bool

__all__ = [
    "FREE_THREADED",
    "GIL_USED",
    "BundleConfig",
    "BundleDevConfig",
    "BundleEntrySpec",
    "BundleOutput",
    "BundleResult",
    "Bundler",
    "JsTestCaseResult",
    "JsTestFileResult",
    "JsTestReport",
    "NpmInstallConfig",
    "NpmInstallResult",
    "NpmResolvedPackage",
    "SSRPool",
    "SSRResult",
    "SourceWatcher",
    "TypeDeclarationGenerator",
    "install_npm_packages",
    "minify_css",
    "precompress_assets",
    "read_js_lockfile",
    "run_js_tests",
]

@final
class BundleEntrySpec:
    entry: str
    target: str
    output_name: str | None
    hash: bool
    def __new__(
        cls,
        entry: str,
        target: str = ...,
        output_name: str | None = None,
        hash: bool = False,
    ) -> BundleEntrySpec: ...
    def __repr__(self) -> str: ...

@final
class BundleOutput:
    @property
    def path(self) -> str: ...
    @property
    def size(self) -> int: ...
    @property
    def is_entry(self) -> bool: ...
    @property
    def target(self) -> str: ...
    def __new__(
        cls,
        path: str,
        size: int,
        is_entry: bool,
        target: str = ...,
    ) -> BundleOutput: ...
    def __repr__(self) -> str: ...

@final
class BundleResult:
    @property
    def outputs(self) -> list[BundleOutput]: ...
    @property
    def duration_ms(self) -> int: ...
    @property
    def warnings(self) -> list[str]: ...
    def __new__(
        cls,
        outputs: list[BundleOutput],
        duration_ms: int,
        warnings: list[str],
    ) -> BundleResult: ...
    def __repr__(self) -> str: ...

@final
class BundleConfig:
    entry: str
    outdir: str
    minify: bool
    sourcemap: bool
    target: str
    entries: list[BundleEntrySpec]
    project_root: str | None
    aliases: dict[str, str]
    external: list[str]
    manifest: bool
    def __new__(
        cls,
        entry: str = ...,
        outdir: str = ...,
        minify: bool = True,
        sourcemap: bool = False,
        target: str = ...,
        entries: list[BundleEntrySpec] = ...,
        project_root: str | None = None,
        aliases: dict[str, str] | None = None,
        external: list[str] = ...,
        manifest: bool = False,
    ) -> BundleConfig: ...
    def entry_path(self) -> str: ...
    def output_path(self) -> str: ...

@final
class BundleDevConfig:
    entry: str
    watch_dirs: list[str]
    hmr_port: int
    extensions: list[str]
    debounce_ms: int
    def __new__(
        cls,
        entry: str,
        watch_dirs: list[str] = ...,
        hmr_port: int = 5173,
        extensions: list[str] = ...,
        debounce_ms: int = 100,
    ) -> BundleDevConfig: ...

@final
class SourceWatcher:
    def __new__(
        cls,
        watch_dirs: list[str],
        extensions: list[str] | None = None,
        debounce_ms: int = 100,
    ) -> SourceWatcher: ...
    def start(self) -> None: ...
    def stop(self) -> None: ...
    def poll_events(self, timeout_ms: int | None = None) -> list[str]: ...
    def notify_type_change(self, version: str) -> None: ...
    def notify_reload(self) -> None: ...

@final
class SSRResult:
    @property
    def head(self) -> list[str]: ...
    @property
    def body(self) -> str: ...
    def __new__(cls, head: list[str], body: str) -> SSRResult: ...

@final
class SSRPool:
    @property
    def generation(self) -> int: ...
    @property
    def cache_len(self) -> int: ...
    def __new__(cls, bundle_path: str, pool_size: int = 4, timeout_ms: int = 1000) -> SSRPool: ...
    def render(self, component: str, page_json: str) -> SSRResult: ...
    def invalidate(self) -> None: ...
    def shutdown(self) -> None: ...

@final
class TypeDeclarationGenerator:
    def __new__(cls, strip_internal: bool = True) -> TypeDeclarationGenerator: ...
    def emit_dts(self, filename: str, source_text: str) -> str: ...

@final
class NpmInstallConfig:
    project_dir: str
    dependencies: dict[str, str]
    dev_dependencies: dict[str, str]
    registry_url: str
    cache_dir: str | None
    lockfile_path: str | None
    frozen: bool
    offline: bool
    include_dev: bool
    def __new__(
        cls,
        project_dir: str,
        dependencies: dict[str, str],
        dev_dependencies: dict[str, str] | None = None,
        registry_url: str = ...,
        cache_dir: str | None = None,
        lockfile_path: str | None = None,
        frozen: bool = False,
        offline: bool = False,
        include_dev: bool = True,
    ) -> NpmInstallConfig: ...
    def __repr__(self) -> str: ...

@final
class NpmResolvedPackage:
    @property
    def name(self) -> str: ...
    @property
    def version(self) -> str: ...
    @property
    def integrity(self) -> str: ...
    @property
    def resolved_url(self) -> str: ...
    @property
    def dependencies(self) -> dict[str, str]: ...
    def __new__(
        cls,
        name: str,
        version: str,
        integrity: str,
        resolved_url: str,
        dependencies: dict[str, str] | None = None,
    ) -> NpmResolvedPackage: ...
    def __repr__(self) -> str: ...

@final
class NpmInstallResult:
    @property
    def packages(self) -> list[NpmResolvedPackage]: ...
    @property
    def lockfile_path(self) -> str: ...
    @property
    def from_cache_count(self) -> int: ...
    @property
    def downloaded_count(self) -> int: ...
    @property
    def duration_ms(self) -> int: ...
    def __new__(
        cls,
        packages: list[NpmResolvedPackage],
        lockfile_path: str,
        from_cache_count: int,
        downloaded_count: int,
        duration_ms: int,
    ) -> NpmInstallResult: ...
    def __repr__(self) -> str: ...

@final
class JsTestCaseResult:
    @property
    def name(self) -> str: ...
    @property
    def suite(self) -> str: ...
    @property
    def passed(self) -> bool: ...
    @property
    def skipped(self) -> bool: ...
    @property
    def duration_ms(self) -> float: ...
    @property
    def error(self) -> str | None: ...
    @property
    def logs(self) -> list[str]: ...
    def __new__(
        cls,
        name: str,
        suite: str,
        passed: bool,
        skipped: bool,
        duration_ms: float,
        error: str | None = None,
        logs: list[str] = ...,
    ) -> JsTestCaseResult: ...
    def __repr__(self) -> str: ...

@final
class JsTestFileResult:
    @property
    def file(self) -> str: ...
    @property
    def cases(self) -> list[JsTestCaseResult]: ...
    @property
    def passed(self) -> int: ...
    @property
    def failed(self) -> int: ...
    @property
    def skipped(self) -> int: ...
    @property
    def duration_ms(self) -> float: ...
    @property
    def file_error(self) -> str | None: ...
    def __new__(
        cls,
        file: str,
        cases: list[JsTestCaseResult],
        passed: int,
        failed: int,
        skipped: int,
        duration_ms: float,
        file_error: str | None = None,
    ) -> JsTestFileResult: ...
    def __repr__(self) -> str: ...

@final
class JsTestReport:
    @property
    def files(self) -> list[JsTestFileResult]: ...
    @property
    def total(self) -> int: ...
    @property
    def passed(self) -> int: ...
    @property
    def failed(self) -> int: ...
    @property
    def skipped(self) -> int: ...
    @property
    def duration_ms(self) -> float: ...
    @property
    def ok(self) -> bool: ...
    def __new__(
        cls,
        files: list[JsTestFileResult],
        total: int,
        passed: int,
        failed: int,
        skipped: int,
        duration_ms: float,
    ) -> JsTestReport: ...
    def __repr__(self) -> str: ...

@final
class Bundler:
    @property
    def config(self) -> BundleConfig | None: ...
    @property
    def dev_config(self) -> BundleDevConfig | None: ...
    def __new__(
        cls,
        config: BundleConfig | None = None,
        *,
        dev_config: BundleDevConfig | None = None,
    ) -> Bundler: ...
    @classmethod
    def from_config(
        cls,
        config: BundleConfig,
        *,
        dev_config: BundleDevConfig | None = None,
    ) -> Bundler: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        _exc_type: type[BaseException] | None = None,
        _exc_value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> bool: ...
    def build(self, config: BundleConfig | None = None) -> BundleResult: ...
    def start_dev(self, config: BundleDevConfig | None = None) -> None: ...
    def stop_dev(self) -> None: ...
    def poll_events(self, timeout_ms: int | None = None) -> list[str]: ...
    def transform_file(self, path: str, source: str) -> str: ...
    def check_file(self, path: str, source: str) -> list[str]: ...
    def notify_type_change(self, version: str | None = None) -> None: ...
    def notify_reload(self) -> None: ...
    def hmr_url(self) -> str | None: ...
    def is_dev_mode(self) -> bool: ...

def minify_css(css_source: str) -> str: ...
def precompress_assets(
    root: str,
    paths: list[str],
    *,
    min_size: int = 1024,
    threads: int | None = None,
) -> list[str]: ...
def install_npm_packages(config: NpmInstallConfig) -> NpmInstallResult: ...
def read_js_lockfile(path: str) -> list[NpmResolvedPackage]: ...
def run_js_tests(
    files: list[str],
    project_root: str,
    aliases: dict[str, str] | None = None,
    filter: str | None = None,
    timeout_ms: int = 5000,
    bail: bool = False,
    threads: int | None = None,
) -> JsTestReport: ...
