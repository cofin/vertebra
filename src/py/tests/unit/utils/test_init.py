import subprocess
import sys
from typing import Any

import msgspec
import pytest

import vertebra
import vertebra.framework
import vertebra.typing
import vertebra.utils.concurrency
from vertebra.typing import MissingDependencyError, reset_dependency_cache


class _ColdImportCase(msgspec.Struct, frozen=True):
    """Single cold-interpreter import-isolation probe or compatible batch."""

    case_id: str
    script: str
    blocked_modules: tuple[str, ...] = ()
    meta_path_blocked_roots: tuple[str, ...] = ()


_COLD_IMPORT_CASES: tuple[_ColdImportCase, ...] = (
    _ColdImportCase(
        case_id="core-and-utils-lazy",
        script="""
import sys

import vertebra.utils.module_loader
for mod in ('ast', 'inspect', 'pathlib'):
    assert mod not in sys.modules, f'Eagerly loaded {mod} by module_loader'

import vertebra.utils.concurrency
for mod in (
    'vertebra.utils.concurrency._loops',
    'vertebra.utils.concurrency._pool',
    'vertebra.utils.concurrency._portal',
    'vertebra.utils.concurrency._tasks',
):
    assert mod not in sys.modules, f'Eagerly loaded {mod} by utils.concurrency'

import vertebra.storage
for mod in (
    'vertebra.storage._async',
    'vertebra.storage._sync',
    'vertebra.storage.arrow',
    'vertebra.storage.config',
):
    assert mod not in sys.modules, f'Eagerly loaded {mod} by storage'

import vertebra.di as di
for name in di.__all__:
    getattr(di, name)
assert 'vertebra.framework' not in sys.modules, [k for k in sys.modules if 'vertebra.framework' in k]
assert 'anyio' not in sys.modules

import asyncio

def sync_val() -> str:
    return 'sync-ok'

async def async_val() -> str:
    return 'async-ok'

reg = di.DIRegistry(
    'standalone',
    [
        di.Provider(sync_val, key='sync_val', scope='app', sync_to_thread=False),
        di.Provider(async_val, key='async_val', scope='app'),
    ],
).freeze()

async def run_di() -> None:
    async with di.DIContext(reg, 'app') as ctx:
        assert ctx.solve_sync('sync_val') == 'sync-ok'
        assert await ctx.solve('async_val') == 'async-ok'

asyncio.run(run_di())
assert 'vertebra.framework' not in sys.modules
assert 'anyio' not in sys.modules

from vertebra.cache import AsyncCacheStore, CacheStats, SyncCacheStore
cache_sync = SyncCacheStore('memory://')
_cache_async = AsyncCacheStore('memory://')
cache_sync.set('k', b'v')
assert cache_sync.get('k') == b'v'
assert CacheStats().capacity == 0
forbidden_cache = [m for m in sys.modules if m.startswith(('advanced_alchemy', 'sqlalchemy', 'vertebra.extensions'))]
assert not forbidden_cache, forbidden_cache

from vertebra.build.packaging.plugin import PackagingPlugin
assert 'vacpack' not in sys.modules
assert PackagingPlugin().name == 'vertebra'

import vertebra.framework.plugins
assert 'click' not in sys.modules

import vertebra.server.offload
import vertebra.server.routing.compiled
import vertebra.server.routing.paths
framework_loaded = {'litestar', 'starlette', 'fastapi', 'flask', 'django'}.intersection(sys.modules)
assert not framework_loaded, f'Unexpected framework imports: {framework_loaded}'

import vertebra.agent.a2a._v03_compat
a2a_forbidden = ('a2a.compat.v0_3.rest_adapter', 'a2a.compat.v0_3.jsonrpc_adapter', 'a2a.server.routes')
a2a_loaded = [name for name in a2a_forbidden if name in sys.modules]
assert not a2a_loaded, f'Unexpected a2a imports: {a2a_loaded}'
""",
    ),
    _ColdImportCase(
        case_id="framework-lazy-and-stores",
        script="""
import sys
import time

t0 = time.perf_counter()
import vertebra

assert 'vertebra.framework.problem_details' not in sys.modules
assert 'vertebra.framework.exceptions' not in sys.modules

import vertebra.framework
duration = time.perf_counter() - t0
forbidden_fw = (
    'vertebra.framework.frontend.inertia',
    'vertebra.framework.frontend.ssr',
    'vertebra.framework.realtime.live',
    'vertebra.extensions.litestar',
    'vertebra.framework.problem_details',
    'vertebra.framework.exceptions',
)
loaded_fw = [m for m in forbidden_fw if m in sys.modules]
assert not loaded_fw, f'Eagerly loaded: {loaded_fw}'
assert 'mcp' not in vertebra.framework.__all__, 'mcp in __all__'
assert 'a2a' not in vertebra.framework.__all__, 'a2a in __all__'
assert duration < 0.20, f'Import took too long: {duration}s'

import vertebra.framework.realtime.channels
import vertebra.framework.stores
assert 'vertebra.extensions.litestar' not in sys.modules, 'litestar extension imported by framework channels/stores'

from vertebra import Vertebra, get
app = Vertebra()
assert isinstance(app, Vertebra)
assert callable(get)
forbidden_app = (
    'litestar',
    'vertebra.db.adapters.redis',
    'vertebra.db.adapters.valkey',
    'vertebra.server.mounts.spec',
    'vertebra.server.offload',
    'vertebra.server.discovery',
    'vertebra.framework._welcome',
)
loaded_app = [name for name in forbidden_app if name in sys.modules]
assert not loaded_app, f'Unexpectedly loaded on Vertebra(): {loaded_app}'

assert 'vertebra.cache' in vertebra.__lazy_modules__
assert 'vertebra.wasm' in vertebra.__lazy_modules__
assert 'vertebra._vertebra' not in sys.modules or hasattr(vertebra, 'Request')
assert vertebra.Request is not None
assert vertebra.Response is not None
assert callable(vertebra.main_cli)
assert 'main_cli' not in vertebra.__all__

from vertebra.framework.problem_details import ProblemDetailsPlugin as _PDP
assert 'vertebra.framework.problem_details' in sys.modules
assert _PDP.__name__ == 'ProblemDetailsPlugin'

from vertebra.framework.telemetry import OpenSpanInfo, TelemetryConfig, TelemetryPlugin
plugin = TelemetryPlugin(TelemetryConfig())
assert OpenSpanInfo is not None
assert 'opentelemetry' not in sys.modules
assert 'opentelemetry.trace' not in sys.modules
assert plugin.config.emit_otel is False
""",
    ),
    _ColdImportCase(
        case_id="agent-lazy-and-ui",
        script="""
import sys
import vertebra.agent

lazy_subpkgs = (
    'vertebra.agent.ui',
    'vertebra.agent.live',
    'vertebra.agent.artifacts',
    'vertebra.agent.environments',
    'vertebra.agent.eval',
    'vertebra.agent.gcp',
)
assert 'vertebra.agent.classifiers' not in sys.modules
for mod in lazy_subpkgs:
    assert mod not in sys.modules, mod

gate_cls = vertebra.agent.classifiers.ClassifierToolGate
assert gate_cls.__name__ == 'ClassifierToolGate'
assert 'vertebra.agent.classifiers' in sys.modules
assert 'vertebra.agent.classifiers.gate' in sys.modules
assert 'vertebra.agent.classifiers.gemini' not in sys.modules

from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
AgentPlugin(AgentPluginConfig(live=None))
for mod in lazy_subpkgs:
    assert mod not in sys.modules, mod

assert vertebra.agent.ui.Surface.__name__ == 'Surface'
assert vertebra.agent.live.GeminiLiveBridge.__name__ == 'GeminiLiveBridge'
assert 'vertebra.agent.ui' in sys.modules
assert 'vertebra.agent.live' in sys.modules

from vertebra.agent.ui import Button, Card, Metric, Surface, Text
assert Button is not None and Metric is not None
surface = Surface(id='clean', root=Card(id='root', title='Clean', children=(Text(id='t', text='hi'),)))
assert 'createSurface' in surface.to_a2ui_json()
assert '<!DOCTYPE html>' in surface.to_sep1865_html()
assert 'pydantic' not in sys.modules
""",
    ),
    _ColdImportCase(
        case_id="alchemy-sqlspec-fresh-broker-plugin",
        script="""
import sys
import vertebra.extensions.alchemy as alchemy_pkg
import vertebra.extensions.alchemy.broker as broker_mod
from vertebra.extensions.alchemy.broker import SyncSessionBroker
import vertebra.extensions.sqlspec as sqlspec_pkg
import vertebra.extensions.sqlspec.plugin as sqlspec_plugin_mod
from vertebra.extensions.sqlspec.plugin import ProxyAsyncConfig, ProxySyncConfig

for forbidden in (
    'vertebra.framework',
    'vertebra.server',
    'vertebra.extensions.broker.plugin',
):
    assert forbidden not in sys.modules, f'Unexpectedly imported {forbidden}'

assert 'BrokerPlugin' in broker_mod.__all__
assert broker_mod.SyncSessionBroker is SyncSessionBroker
assert 'BrokerPlugin' in sqlspec_plugin_mod.__all__
assert sqlspec_plugin_mod.ProxyAsyncConfig is ProxyAsyncConfig
assert sqlspec_plugin_mod.ProxySyncConfig is ProxySyncConfig

from vertebra.extensions.broker.plugin import BrokerPlugin as CanonicalBrokerPlugin
assert broker_mod.BrokerPlugin is CanonicalBrokerPlugin
assert alchemy_pkg.BrokerPlugin is CanonicalBrokerPlugin
assert sqlspec_plugin_mod.BrokerPlugin is CanonicalBrokerPlugin
assert sqlspec_pkg.BrokerPlugin is CanonicalBrokerPlugin
""",
    ),
    _ColdImportCase(
        case_id="fastapi-fastpath-no-starlette",
        script="""
import importlib
import sys

fastpath_mod = importlib.import_module('vertebra.extensions.fastapi.fastpath')
assert 'vertebra.extensions.starlette' not in sys.modules
assert 'vertebra.extensions.starlette.responses' not in sys.modules
initial_types = fastpath_mod.BUFFERED_RESPONSE_TYPES
assert isinstance(initial_types, frozenset)
assert 'vertebra.extensions.starlette' not in sys.modules
assert 'vertebra.extensions.starlette.responses' not in sys.modules
fastapi_mod = importlib.import_module('vertebra.extensions.fastapi')
json_cls = fastapi_mod.JSONResponse
resp = json_cls({'fast': True}, status_code=201)
assert json_cls in fastpath_mod.BUFFERED_RESPONSE_TYPES
fastpath_base = importlib.import_module('vertebra.extensions.web.fastpath_base')
serialized = fastpath_base.serialize_buffered_response(resp, default_status=200)
assert serialized is not None
assert serialized[0] == 201
assert serialized[2] is resp.body
assert 'vertebra.extensions.starlette' not in sys.modules
assert 'vertebra.extensions.starlette.responses' not in sys.modules
""",
    ),
    _ColdImportCase(
        case_id="param-order-from-header",
        script="from vertebra import FromHeader",
    ),
    _ColdImportCase(
        case_id="param-order-json-body",
        script="from vertebra.framework.params import JSONBody",
    ),
    _ColdImportCase(
        case_id="param-order-params",
        script="import vertebra.framework.params",
    ),
    _ColdImportCase(
        case_id="param-order-di-registry",
        script="from vertebra.di.registry import DIRegistry",
    ),
    _ColdImportCase(
        case_id="server-order-mounts-runners",
        script="import vertebra.server.mounts.runners\nimport vertebra.server.worker.lifespan",
    ),
    _ColdImportCase(
        case_id="agent-order-planning-workflow",
        script="""
import vertebra.agent.planning
import vertebra.agent.workflow
from vertebra.agent.planning import PlanNode, PlanTree
from vertebra.agent.workflow import Workflow

tree = PlanTree(root_id='root')
tree.add_node(PlanNode(id='step1', title='Step 1'))
wf = tree.to_workflow()
assert isinstance(wf, Workflow)
assert 'step1' in wf.nodes
""",
    ),
    _ColdImportCase(
        case_id="agent-order-workflow-planning",
        script="""
import vertebra.agent.workflow
import vertebra.agent.planning
from vertebra.agent.planning import PlanNode, PlanTree
from vertebra.agent.workflow import Workflow

tree = PlanTree(root_id='root')
tree.add_node(PlanNode(id='step1', title='Step 1'))
wf = tree.to_workflow()
assert isinstance(wf, Workflow)
assert 'step1' in wf.nodes
""",
    ),
    _ColdImportCase(
        case_id="agent-order-full",
        script="""
import vertebra.agent
import vertebra.agent.agents
import vertebra.agent.planning
import vertebra.agent.workflow
from vertebra.agent.planning import PlanNode, PlanTree
from vertebra.agent.workflow import Workflow

tree = PlanTree(root_id='root')
tree.add_node(PlanNode(id='step1', title='Step 1'))
wf = tree.to_workflow()
assert isinstance(wf, Workflow)
assert 'step1' in wf.nodes
""",
    ),
    _ColdImportCase(
        case_id="sqlspec-core-without-litestar",
        blocked_modules=("litestar",),
        script="""
import importlib

modules = [
    'vertebra.extensions.sqlspec',
    'vertebra.extensions.sqlspec.plugin',
    'vertebra.extensions.sqlspec.provider',
    'vertebra.extensions.sqlspec.proxy',
    'vertebra.extensions.sqlspec.storage',
    'vertebra.extensions.sqlspec.driver',
    'vertebra.extensions.sqlspec.reconcile',
]
adapters = (
    'bigquery', 'databricks', 'datafusion', 'db2', 'duckdb', 'mssql',
    'mysql', 'oracle', 'postgres', 'spanner', 'sqlite', 'sybase',
)
merged_dd = {'db2', 'duckdb', 'mssql', 'mysql', 'postgres', 'sqlite'}
for adapter in adapters:
    suffixes = ('', '.config', '.driver', '.core', '.events', '.reconcile')
    if adapter not in merged_dd:
        suffixes = (*suffixes, '.data_dictionary')
    for suffix in suffixes:
        modules.append(f'vertebra.extensions.sqlspec.adapters.{adapter}{suffix}')

for mod_name in modules:
    importlib.import_module(mod_name)

import vertebra.extensions.sqlspec as sqlspec_ext
import vertebra.extensions.sqlspec.plugin as plugin_mod
from vertebra.extensions.sqlspec.adapters.oracle.config import OracleSyncConfig
from vertebra.extensions.sqlspec.adapters.oracle.events import OracleEventQueueStore
from vertebra.extensions.sqlspec.adapters.postgres.config import PostgresSyncConfig
from vertebra.extensions.sqlspec.adapters.postgres.events import PostgresEventQueueStore
from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteSyncConfig
from vertebra.typing import ImproperConfigurationError, MissingDependencyError

oracle_idx = OracleEventQueueStore(
    OracleSyncConfig(dsn='oracle://scott:tiger@localhost:1521/FREEPDB1', share_pool=False)
).get_companion_indexes()
assert len(oracle_idx) == 1 and oracle_idx[0].table and oracle_idx[0].ddl

pg_idx = PostgresEventQueueStore(
    PostgresSyncConfig(dsn='postgresql://localhost:5432/app', share_pool=False)
).get_companion_indexes()
assert len(pg_idx) == 1 and pg_idx[0].table and pg_idx[0].ddl

assert sqlspec_ext.SQLSpecPlugin is plugin_mod.SQLSpecPlugin
native_plugin = plugin_mod.create_sqlspec_plugin(
    SQLiteSyncConfig(path=':memory:', share_pool=False),
    framework='vertebra',
)
assert isinstance(native_plugin, sqlspec_ext.SQLSpecPlugin)

try:
    plugin_mod.create_sqlspec_plugin()
except ImproperConfigurationError:
    pass
else:
    raise AssertionError('Expected ImproperConfigurationError for empty default-framework call')

try:
    plugin_mod.create_sqlspec_plugin(framework='flask')
except ValueError as exc:
    assert 'Unsupported framework host' in str(exc), str(exc)
else:
    raise AssertionError("Expected ValueError for unsupported framework='flask'")

for probe in (
    lambda: SQLiteSyncConfig.litestar_store_class,
    lambda: OracleSyncConfig.litestar_store_class,
    lambda: PostgresSyncConfig.litestar_store_class,
    lambda: plugin_mod.create_sqlspec_plugin(framework='litestar'),
):
    try:
        probe()
    except MissingDependencyError as exc:
        assert exc.install_package == 'litestar', exc.install_package
        assert 'litestar' in str(exc), str(exc)
    else:
        raise AssertionError('Expected MissingDependencyError for litestar')
""",
    ),
    _ColdImportCase(
        case_id="extensions-without-litestar",
        blocked_modules=(
            "litestar",
            "litestar_queues",
            "advanced_alchemy.extensions.litestar",
            "vertebra.extensions.litestar",
        ),
        script="""
import importlib
import sys

starlette_pkg = importlib.import_module('vertebra.extensions.starlette')
for sub in ('fastpath', 'responses'):
    importlib.import_module(f'vertebra.extensions.starlette.{sub}')
assert hasattr(starlette_pkg, 'VertebraPlugin')

flask_pkg = importlib.import_module('vertebra.extensions.flask')
for sub in (
    'cache', 'channels', 'fastpath', 'json_provider', 'mail', 'mcp',
    'offload', 'openapi', 'plugin', 'queues', 'router', 'sessions', 'storage', 'vite',
):
    importlib.import_module(f'vertebra.extensions.flask.{sub}')
assert hasattr(flask_pkg, 'VertebraPlugin')

cross = [m for m in sys.modules if m.startswith('vertebra.extensions.litestar') and sys.modules[m] is not None]
assert not cross, f'Unexpected litestar imports: {cross}'

import vertebra.extensions.alchemy.plugin as p
assert hasattr(p, 'create_starlette_alchemy')
""",
    ),
    _ColdImportCase(
        case_id="alchemy-sqlspec-blocked-broker-plugin",
        blocked_modules=("vertebra.framework", "vertebra.server", "vertebra.extensions.broker.plugin"),
        script="""
import vertebra.extensions.alchemy.broker as broker_mod
from vertebra.extensions.alchemy.broker import SyncSessionBroker
import vertebra.extensions.sqlspec.plugin as sqlspec_plugin_mod
from vertebra.extensions.sqlspec.plugin import ProxyAsyncConfig, ProxySyncConfig
from vertebra.typing import MissingDependencyError

assert 'BrokerPlugin' in broker_mod.__all__
assert 'BrokerPlugin' in dir(broker_mod)
sync_broker = SyncSessionBroker(capacity=1)
assert sync_broker.acquire() is True
sync_broker.release()
try:
    getattr(broker_mod, 'BrokerPlugin')
except (MissingDependencyError, ImportError):
    pass
else:
    raise AssertionError('Expected MissingDependencyError or ImportError for alchemy.broker.BrokerPlugin')
assert broker_mod.SyncSessionBroker is SyncSessionBroker

assert 'BrokerPlugin' in sqlspec_plugin_mod.__all__
assert 'BrokerPlugin' in dir(sqlspec_plugin_mod)
assert sqlspec_plugin_mod.ProxyAsyncConfig is ProxyAsyncConfig
assert sqlspec_plugin_mod.ProxySyncConfig is ProxySyncConfig
try:
    getattr(sqlspec_plugin_mod, 'BrokerPlugin')
except (MissingDependencyError, ImportError):
    pass
else:
    raise AssertionError('Expected MissingDependencyError or ImportError for sqlspec.plugin.BrokerPlugin')
assert sqlspec_plugin_mod.ProxyAsyncConfig is ProxyAsyncConfig
assert sqlspec_plugin_mod.ProxySyncConfig is ProxySyncConfig
""",
    ),
    _ColdImportCase(
        case_id="fastapi-blocked-deps",
        blocked_modules=(
            "fastapi",
            "fastapi.responses",
            "starlette",
            "starlette.routing",
            "starlette.responses",
            "starlette.requests",
            "litestar",
            "litestar_queues",
            "vertebra.extensions.starlette",
            "vertebra.extensions.litestar",
        ),
        script="""
import importlib
import sys
from types import SimpleNamespace
from vertebra.typing import MissingDependencyError

pkg = importlib.import_module('vertebra.extensions.fastapi')
for sub_name in ('plugin', 'fastpath', 'dependencies'):
    sub = importlib.import_module(f'vertebra.extensions.fastapi.{sub_name}')
    assert sub is not None
fastpath_base = importlib.import_module('vertebra.extensions.web.fastpath_base')
assert isinstance(fastpath_base.BUFFERED_RESPONSE_TYPES, frozenset)
assert hasattr(pkg, 'SharedQueueBackend')
cross = [
    m for m in sys.modules
    if m.startswith(('vertebra.extensions.starlette', 'vertebra.extensions.litestar')) and sys.modules[m] is not None
]
assert not cross, f'Unexpected cross-imports: {cross}'
docs_mod = importlib.import_module('vertebra.extensions.web.docs')
for fn in (
    lambda: pkg.mount_mcp_routes(SimpleNamespace()),
    lambda: getattr(pkg, 'JSONResponse'),
    lambda: pkg.mount_docs_routes(SimpleNamespace(routes=[])),
    lambda: docs_mod.mount_starlette_health_endpoint(SimpleNamespace(routes=[]), '/health'),
):
    try:
        fn()
    except MissingDependencyError:
        pass
    else:
        raise AssertionError('Expected MissingDependencyError when fastapi is blocked')
""",
    ),
    _ColdImportCase(
        case_id="starlette-blocked-deps",
        blocked_modules=(
            "starlette",
            "starlette.routing",
            "starlette.responses",
            "starlette.requests",
            "starlette.middleware",
        ),
        script="""
import importlib
import sys
from types import SimpleNamespace

pkg = importlib.import_module('vertebra.extensions.starlette')
for sub in ('fastpath', 'responses'):
    importlib.import_module(f'vertebra.extensions.starlette.{sub}')
for loaded_name in list(sys.modules):
    if loaded_name.startswith('vertebra.extensions.litestar'):
        raise AssertionError(f'Unexpected litestar import: {loaded_name}')
assert hasattr(pkg, 'VertebraPlugin')

from vertebra.extensions.web import fastpath_base
from vertebra.extensions.web.docs import mount_starlette_docs_routes
from vertebra.extensions.starlette import (
    OpenAPIConfig,
    VertebraPlugin,
    ViteExtension,
    mount_docs_routes,
    mount_mcp_routes,
)
from vertebra.extensions.starlette import responses as starlette_responses
from vertebra.framework.frontend.vite import clear_vite_bridges, vite_asset, vite_hmr_client
from vertebra.framework.queues import (
    MemoryQueueBackend,
    QueueService,
    attach_queue_service,
    get_queue_service,
)
from vertebra.typing import MissingDependencyError

clear_vite_bridges()
vite_ext = ViteExtension()
app = SimpleNamespace(routes=[], state=SimpleNamespace())
vite_ext.init_app(app)
assert '<script' in vite_asset('src/main.ts')
assert vite_hmr_client() == ''

qsvc = attach_queue_service(app, QueueService(backend=MemoryQueueBackend()))
assert get_queue_service(app) is qsvc

for fn in (
    lambda: VertebraPlugin(app),
    lambda: mount_docs_routes(app, OpenAPIConfig()),
    lambda: mount_starlette_docs_routes(app, OpenAPIConfig()),
    lambda: mount_mcp_routes(app),
    lambda: fastpath_base.get_starlette_request_cls(),
    lambda: getattr(starlette_responses, 'JSONResponse'),
):
    try:
        fn()
    except MissingDependencyError:
        pass
    else:
        raise AssertionError('Expected MissingDependencyError when starlette is missing')
""",
    ),
    _ColdImportCase(
        case_id="flask-blocked-deps",
        blocked_modules=("flask", "flask.json", "flask.json.provider", "flask.sessions", "werkzeug"),
        script="""
import importlib
import sys
from types import SimpleNamespace
from vertebra.typing import MissingDependencyError

pkg = importlib.import_module('vertebra.extensions.flask')
for sub in (
    'cache', 'channels', 'fastpath', 'json_provider', 'mail', 'mcp',
    'offload', 'openapi', 'plugin', 'queues', 'router', 'sessions', 'storage', 'vite',
):
    importlib.import_module(f'vertebra.extensions.flask.{sub}')
cross = [m for m in sys.modules if m.startswith('vertebra.extensions.litestar') and sys.modules[m] is not None]
assert not cross, f'Unexpected litestar imports: {cross}'
assert hasattr(pkg, 'VertebraPlugin')

fake_app = SimpleNamespace(extensions={}, view_functions={})
for hook in (
    lambda: pkg.VertebraPlugin(fake_app),
    lambda: pkg.attach_mcp_routes(fake_app),
    lambda: pkg.attach_openapi_docs(fake_app),
    lambda: pkg.attach_channels(fake_app),
    lambda: pkg.attach_vite(fake_app),
    lambda: pkg.MailBackend().init_app(fake_app),
    lambda: pkg.QueueBackend().init_app(fake_app),
    lambda: getattr(pkg, 'JSONProvider'),
    lambda: getattr(pkg, 'CacheSession'),
    lambda: getattr(pkg, 'CacheSessionInterface'),
):
    try:
        hook()
    except MissingDependencyError as exc:
        assert 'flask' in str(exc), str(exc)
    else:
        raise AssertionError('Expected MissingDependencyError when flask is blocked')
""",
    ),
    _ColdImportCase(
        case_id="flask-caching-blocked",
        blocked_modules=("flask_caching", "flask_caching.backends", "flask_caching.backends.base"),
        script="""
import importlib
import sys
from vertebra.typing import MissingDependencyError

pkg = importlib.import_module('vertebra.extensions.flask')
for sub in (
    'cache', 'channels', 'fastpath', 'json_provider', 'mail', 'mcp',
    'offload', 'openapi', 'plugin', 'queues', 'router', 'sessions', 'storage', 'vite',
):
    importlib.import_module(f'vertebra.extensions.flask.{sub}')
cross = [m for m in sys.modules if m.startswith('vertebra.extensions.litestar') and sys.modules[m] is not None]
assert not cross, f'Unexpected litestar imports: {cross}'
assert hasattr(pkg, 'VertebraPlugin')
cache_mod = sys.modules['vertebra.extensions.flask.cache']
try:
    cache_mod.FlaskCachingBackend()
except MissingDependencyError as exc:
    assert 'flask-caching' in str(exc), str(exc)
else:
    raise AssertionError('Expected MissingDependencyError when flask_caching is blocked')
""",
    ),
    _ColdImportCase(
        case_id="cli-without-flask",
        blocked_modules=("flask", "flask.cli", "vertebra.extensions.flask", "vertebra.extensions.flask.plugin"),
        script="""
import click
import importlib
import sys

cli_mod = importlib.import_module('vertebra.cli')
assert cli_mod.cli is not None
listed = cli_mod.cli.list_commands(click.Context(cli_mod.cli))
assert 'flask' not in listed
assert 'shell' in listed
assert sys.modules.get('flask') is None
assert sys.modules.get('vertebra.extensions.flask') is None
""",
    ),
    _ColdImportCase(
        case_id="litestar-shm-without-queues",
        blocked_modules=(
            "litestar_queues",
            "litestar_queues.backends",
            "litestar_queues.backends.base",
            "litestar_queues.backends.factory",
            "litestar_queues.execution",
            "litestar_queues.execution.base",
            "litestar_queues.models",
        ),
        script="""
import importlib
import sys
from vertebra.typing import MissingDependencyError

shm_mod = importlib.import_module('vertebra.extensions.litestar.queues.shm_backend')
cfg = shm_mod.SharedQueueBackendConfig(segment_name='isolated_ring')
assert cfg.segment_name == 'isolated_ring'
assert 'vertebra.extensions.litestar.queues.backend' not in sys.modules
try:
    getattr(shm_mod, 'SharedQueueBackend')
except MissingDependencyError as exc:
    assert exc.install_package == 'litestar-queues'
else:
    raise AssertionError('Expected MissingDependencyError when accessing SharedQueueBackend')
""",
    ),
    _ColdImportCase(
        case_id="alchemy-isolated-and-blocked-deps",
        blocked_modules=(
            "advanced_alchemy",
            "advanced_alchemy.cache",
            "advanced_alchemy.filters",
            "advanced_alchemy.service",
            "advanced_alchemy.types",
            "advanced_alchemy.types.file_object",
            "sqlalchemy",
            "sqlalchemy.event",
        ),
        script="""
import sys
import vertebra.extensions.alchemy as alchemy_pkg
import vertebra.extensions.alchemy.broker as broker_mod
from vertebra.extensions.alchemy import (
    AsyncConnectionLease,
    AsyncSessionBroker,
    BrokerConfig,
    BrokerMetrics,
    BrokerPlugin,
    StatementPlan,
    SyncConnectionLease,
    SyncSessionBroker,
)
from vertebra.typing import MissingDependencyError

assert SyncSessionBroker is broker_mod.SyncSessionBroker
assert AsyncSessionBroker is broker_mod.AsyncSessionBroker
assert BrokerConfig is broker_mod.BrokerConfig
assert BrokerMetrics is broker_mod.BrokerMetrics
assert BrokerPlugin is broker_mod.BrokerPlugin
assert StatementPlan is broker_mod.StatementPlan
assert SyncConnectionLease is broker_mod.SyncConnectionLease
assert AsyncConnectionLease is broker_mod.AsyncConnectionLease

sync_broker = SyncSessionBroker(capacity=1)
async_broker = AsyncSessionBroker(capacity=1)
assert sync_broker.acquire() is True
assert sync_broker.in_use == 1
sync_broker.release()
assert sync_broker.in_use == 0
assert async_broker.capacity == 1

for forbidden in (
    'vertebra.extensions.alchemy.cache',
    'vertebra.extensions.alchemy.plugin',
    'vertebra.extensions.alchemy.storage',
):
    assert forbidden not in sys.modules, f'Unexpectedly imported {forbidden}'
assert 'vertebra.extensions.alchemy.broker' in sys.modules
assert hasattr(alchemy_pkg, 'SyncSessionBroker')

for symbol_name in ('ServiceGroup', 'create_cache_config', 'AlchemyObjectStoreBackend'):
    try:
        getattr(alchemy_pkg, symbol_name)
    except (MissingDependencyError, ImportError):
        pass
    else:
        raise AssertionError(f'Expected MissingDependencyError or ImportError for {symbol_name}')
""",
    ),
    _ColdImportCase(
        case_id="kv-stores-lazy-blocked",
        meta_path_blocked_roots=("litestar", "sqlspec", "sqlalchemy", "advanced_alchemy"),
        script="""
import sys
import vertebra.extensions.sqlalchemy as sqlalchemy_ext
import vertebra.extensions.sqlspec as sqlspec_ext
import vertebra.framework.stores as stores

assert 'sqlspec' not in sys.modules
assert 'sqlalchemy' not in sys.modules
assert 'vertebra.extensions.sqlspec.store' not in sys.modules
assert 'vertebra.extensions.sqlalchemy.store' not in sys.modules
assert 'SQLSpecStore' not in dir(stores)
assert 'SQLAlchemyStore' not in dir(stores)
assert 'SQLSpecStore' in dir(sqlspec_ext)
assert 'SQLAlchemyStore' in dir(sqlalchemy_ext)
""",
    ),
)


@pytest.mark.parametrize("case", _COLD_IMPORT_CASES, ids=[c.case_id for c in _COLD_IMPORT_CASES])
def test_cold_import_isolation_matrix(case: _ColdImportCase) -> None:
    """Verify cold-interpreter import isolation and blocked-dependency contracts in grouped batches."""
    preamble_lines: list[str] = ["import sys"]
    if case.meta_path_blocked_roots:
        preamble_lines.extend(
            [
                "from importlib.abc import MetaPathFinder",
                f"_BLOCKED_ROOTS = frozenset({case.meta_path_blocked_roots!r})",
                "class _BlockRoots(MetaPathFinder):",
                "    def find_spec(self, fullname, path, target=None):",
                "        if fullname.split('.', 1)[0] in _BLOCKED_ROOTS:",
                "            raise ModuleNotFoundError(f'blocked {fullname}')",
                "        return None",
                "sys.meta_path.insert(0, _BlockRoots())",
            ]
        )
    if case.blocked_modules:
        preamble_lines.extend(
            [
                f"for _mod in {case.blocked_modules!r}:",
                "    sys.modules[_mod] = None",
            ]
        )
    full_script = "\n".join(preamble_lines) + "\n" + case.script
    proc = subprocess.run(
        [sys.executable, "-c", full_script],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert proc.returncode == 0, f"case={case.case_id}\nstdout={proc.stdout}\nstderr={proc.stderr}"


def test_lazy_exports_cache_and_dir() -> None:
    """Verify attribute access caches lazy exports into module __dict__."""
    app_cls = vertebra.framework.Vertebra
    assert "Vertebra" in vertebra.framework.__dict__
    assert vertebra.framework.__dict__["Vertebra"] is app_cls

    struct_cls = vertebra.typing.Struct
    assert "Struct" in vertebra.typing.__dict__
    assert vertebra.typing.__dict__["Struct"] is struct_cls


@pytest.mark.parametrize(
    ("attr_name", "module_name", "expected_dist"),
    [
        ("BaseModel", "pydantic", "pydantic"),
        ("ndarray", "numpy", "numpy"),
        ("Table", "pyarrow", "pyarrow"),
    ],
)
def test_typing_lazy_attributes_raise_with_install_hints(
    monkeypatch: pytest.MonkeyPatch,
    attr_name: str,
    module_name: str,
    expected_dist: str,
) -> None:
    """Lazy attributes on vertebra.typing raise MissingDependencyError naming what to install."""
    monkeypatch.delitem(vertebra.typing.__dict__, attr_name, raising=False)
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            getattr(vertebra.typing, attr_name)
        assert exc_info.value.install_package == expected_dist
        assert expected_dist in exc_info.value.hint
    finally:
        reset_dependency_cache(module_name)


def test_root_lazy_exports_resolve_all_and_surface_server_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify every symbol in vertebra.__all__ and vertebra.framework.__all__ resolves and slim-wheel hints work."""
    assert len(vertebra.__all__) == 32
    assert len(vertebra.framework.__all__) == 35
    assert "Request" in vertebra.__all__
    assert "Response" in vertebra.__all__
    assert "main_cli" not in vertebra.__all__
    assert callable(vertebra.main_cli)
    assert "vertebra.cache" in vertebra.__lazy_modules__
    assert "vertebra.wasm" in vertebra.__lazy_modules__
    for name in vertebra.__all__:
        resolved = getattr(vertebra, name)
        assert resolved is not None
    for name in vertebra.framework.__all__:
        resolved = getattr(vertebra.framework, name)
        assert resolved is not None

    missing_attr = "nonexistent_vertebra_symbol"
    with pytest.raises(AttributeError, match=f"has no attribute {missing_attr!r}"):
        getattr(vertebra, missing_attr)

    monkeypatch.delitem(vertebra.__dict__, "Vertebra", raising=False)

    def _raise_missing(module_name: str) -> Any:
        raise ModuleNotFoundError("No module named 'vertebra.framework'", name=module_name)

    monkeypatch.setattr("vertebra.utils.module_loader.import_module", _raise_missing)
    server_symbol = "Vertebra"
    with pytest.raises(ModuleNotFoundError, match="vertebra-server"):
        getattr(vertebra, server_symbol)


def test_concurrency_lazy_exports_resolve_and_cache() -> None:
    """Verify every exported concurrency symbol resolves and caches in module __dict__."""
    for name in vertebra.utils.concurrency.__all__:
        resolved = getattr(vertebra.utils.concurrency, name)
        assert name in vertebra.utils.concurrency.__dict__
        assert vertebra.utils.concurrency.__dict__[name] is resolved
