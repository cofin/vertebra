SHELL := /bin/bash
# =============================================================================
# Variables
# =============================================================================

ifeq ($(filter oneshell,$(.FEATURES)),)
$(warning GNU Make $(MAKE_VERSION) ignores .ONESHELL, so multi-line recipes such as rs-test, py-test, lint, and check fail. Use GNU Make 4.0 or newer; on macOS run `brew install make` and use `gmake`)
endif

.DEFAULT_GOAL:=help
.ONESHELL:
.EXPORT_ALL_VARIABLES:
MAKEFLAGS += --no-print-directory
.SHELLFLAGS := -eu -o pipefail -c

ifndef VERBOSE
.SILENT:
endif

# Rodete (Internal Linux) detection and overrides
ifneq ($(shell grep -s -q "rodete" /etc/os-release && echo "yes"),)
export NPM_CONFIG_REGISTRY=https://registry.npmjs.org
export PIP_INDEX_URL=https://pypi.org/simple
export UV_INDEX_URL=https://pypi.org/simple
export UV_DEFAULT_INDEX=https://pypi.org/simple
export CARGO_REGISTRIES_CRATES_IO_PROTOCOL=sparse
export CARGO_NET_GIT_FETCH_WITH_CLI=true
endif

export CARGO_TARGET_DIR ?= $(CURDIR)/src/rs/target
export PATH := $(CURDIR)/.venv/bin:$(CURDIR)/.venv/Scripts:$(HOME)/.bun/bin:$(HOME)/.local/bin:$(PATH)
ifneq ($(wildcard $(CURDIR)/.venv/bin/python),)
export PYO3_PYTHON ?= $(CURDIR)/.venv/bin/python
else ifneq ($(wildcard $(CURDIR)/.venv/Scripts/python.exe),)
export PYO3_PYTHON ?= $(CURDIR)/.venv/Scripts/python.exe
else ifneq ($(origin PYO3_PYTHON),undefined)
export PYO3_PYTHON
endif

BLUE := $(shell printf "\033[1;34m")
GREEN := $(shell printf "\033[1;32m")
RED := $(shell printf "\033[1;31m")
YELLOW := $(shell printf "\033[1;33m")
NC := $(shell printf "\033[0m")
INFO := $(shell printf "$(BLUE)ℹ$(NC)")
OK := $(shell printf "$(GREEN)✓$(NC)")
WARN := $(shell printf "$(YELLOW)⚠$(NC)")
ERROR := $(shell printf "$(RED)✖$(NC)")
RUST_ENV := $(HOME)/.cargo/env
DB_EXTENSIONS := mysql bigquery databricks db2 mssql spanner duckdb oracle postgres sqlite redis valkey mongodb sybase
EXTENSIONS := bundler storage $(DB_EXTENSIONS)
STUBTEST_MODULES := vertebra._vertebra vertebra.build._native vertebra.storage._native $(foreach db,$(DB_EXTENSIONS),vertebra.db.adapters.$(db)._native)
WORKSPACE_EXCLUDES := $(addprefix --exclude vertebra-,py test-support $(EXTENSIONS))
DEV_EXT_FLAGS_mysql := --features test-server
PY_LINT_PATHS := conftest.py src/py/vertebra src/py/tests tools docs/examples
NAME ?= pre-refactor
BASELINE ?= pre-refactor
RS_TEST_RUNNER ?= auto

define _NL


endef

.PHONY: help
help:                                               ## Display this help text for Makefile
	@awk -v engines="$(TEST_ENGINES)" 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 } /^\$$\(addsuffix -test,\$$\(TEST_ENGINES\)\):.*##/ { n = split(engines, arr, " "); for (i = 1; i <= n; i++) { desc = (arr[i] == "datafusion") ? " Run datafusion Python test suite" : " Run " arr[i] " Rust, stubtest, and Python test suites"; printf "  \033[36m%-18s\033[0m %s\n", arr[i] "-test", desc } } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)


# =============================================================================
# Setup
# =============================================================================
.PHONY: setup-env
setup-env:                                          ## Configure environment (detects Rodete vs standard Linux/macOS)
	@bash tools/scripts/setup-env.sh

.PHONY: install-uv
install-uv:                                         ## Install uv package manager
	@echo "${INFO} Installing uv..."
	@curl -LsSf https://astral.sh/uv/install.sh | sh >/dev/null 2>&1
	@echo "${OK} UV installed successfully"

.PHONY: install-bun
install-bun:                                        ## Install Bun JavaScript runtime
	@echo "${INFO} Installing bun..."
	@curl -fsSL https://bun.sh/install | bash >/dev/null 2>&1
	@echo "${OK} Bun installed successfully"

.PHONY: install-rust
install-rust:                                       ## Install Rust toolchain via rustup
	@echo "${INFO} Installing Rust toolchain..."
	@curl -fsSL https://sh.rustup.rs | sh -s -- -y >/dev/null 2>&1
	@echo "${OK} Rust installed successfully"

.PHONY: install
install: destroy clean setup-env                    ## Install everything (Python + Rust + TS + native extension)
	@echo "${INFO} Starting fresh installation..."
	@if ! command -v uv >/dev/null 2>&1; then \
		$(MAKE) install-uv; \
	fi
	@if ! command -v bun >/dev/null 2>&1; then \
		$(MAKE) install-bun; \
	fi
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@if ! command -v cargo >/dev/null 2>&1; then \
		$(MAKE) install-rust; \
		if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi; \
	fi
	@uv python pin 3.12 >/dev/null 2>&1
	@uv venv --clear >/dev/null 2>&1
	@uv sync --all-extras --dev --group doc --group polars
	@$(MAKE) ts-install
	@$(MAKE) ts-build
	@$(MAKE) dev
	@echo "${OK} Installation complete"

.PHONY: clean
clean:                                              ## Remove build artifacts and caches
	@echo "${INFO} Cleaning..."
	@# Python caches and artifacts
	@rm -rf .pytest_cache .ruff_cache .mypy_cache .cache site .hypothesis .coverage .coverage.* coverage.xml coverage.json htmlcov .sqlspec >/dev/null 2>&1
	@find . -name '*.egg-info' -o -name '*.pyc' -o -name '*.pyo' -o -name '__pycache__' | xargs rm -rf 2>/dev/null || true
	@find src/py -depth -type d -empty -delete 2>/dev/null || true
	@find . -name '*.so' -path '*/vertebra/*' -exec rm -f {} + >/dev/null 2>&1
	@rm -rf build/ dist/ >/dev/null 2>&1
	@# Rust artifacts
	@rm -rf src/rs/target src/rs/target-ft .profiles tools/pgo/.profiles lcov.info >/dev/null 2>&1
	@# TypeScript/JS artifacts
	@rm -rf src/ts/vertebra-client/dist src/ts/vertebra-client/coverage .biome src/py/vertebra/server/_js/bundle/ >/dev/null 2>&1
	@echo "${OK} Clean"

.PHONY: destroy
destroy:                                            ## Destroy virtual environment
	@rm -rf .venv && echo "${OK} Virtual environment destroyed"

.PHONY: upgrade
upgrade: setup-env                                  ## Upgrade all dependencies (Python, Rust, TS)
	@echo "${INFO} Upgrading Python dependencies (uv)..."
	@uv lock --upgrade && uv sync --all-extras --dev --group doc --group polars
	@echo "${INFO} Upgrading Rust dependencies (cargo)..."
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@(cd src/rs && cargo update)
	@echo "${INFO} Upgrading TS dependencies (bun)..."
	@(cd src/ts/vertebra-client && bun update)
	@echo "${OK} All dependencies upgraded"


.PHONY: ts-install
ts-install:                                         ## Install TS dependencies
	@echo "${INFO} Installing TS dependencies (Bun)..."
	@cd src/ts/vertebra-client && bun install
	@echo "${OK} TS installation complete"

.PHONY: ts-build
ts-build:                                           ## Build TS client package
	@echo "${INFO} Building @vertebra/client..."
	@cd src/ts/vertebra-client && bun run build
	@echo "${OK} TS build complete"

.PHONY: ts-test
ts-test:                                            ## Run TS unit tests
	@echo "${INFO} Running TS tests (Vitest)..."
	@cd src/ts/vertebra-client && \
		NODE_OPTIONS="$${NODE_OPTIONS:+$${NODE_OPTIONS} }--localstorage-file=$${TMPDIR:-/tmp}/vertebra-vitest-localstorage" \
		bun run test
	@echo "${OK} TS tests passed"

.PHONY: ts-coverage
ts-coverage:                                        ## Run TS unit tests with V8 coverage thresholds
	@echo "${INFO} Running TS coverage (Vitest)..."
	@cd src/ts/vertebra-client && \
		NODE_OPTIONS="$${NODE_OPTIONS:+$${NODE_OPTIONS} }--localstorage-file=$${TMPDIR:-/tmp}/vertebra-vitest-localstorage" \
		bun run test:coverage
	@echo "${OK} TS coverage passed"

.PHONY: ts-lint
ts-lint:                                            ## Lint TS package with auto-fixes
	@echo "${INFO} Linting TS package (Biome)..."
	@cd src/ts/vertebra-client && bun run lint:fix
	@echo "${OK} TS lint complete"

.PHONY: dev
dev:                                                ## Install native extensions in debug mode for development
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@rm -f "$(CARGO_TARGET_DIR)/release/vertebra-server"
	@(cd src/rs && $(if $(PYO3_PYTHON),PYO3_PYTHON="$$(realpath "$(PYO3_PYTHON)")",) cargo build --workspace $(WORKSPACE_EXCLUDES))
	@uv run --no-sync maturin develop --uv
	@uv run --no-sync maturin develop --uv -m src/rs/vertebra-http/Cargo.toml
	@set -euo pipefail$(_NL)$(foreach ext,$(EXTENSIONS),uv run --no-sync maturin develop --uv -m src/rs/vertebra-$(ext)/Cargo.toml$(if $(DEV_EXT_FLAGS_$(ext)), $(DEV_EXT_FLAGS_$(ext)))$(_NL))

# =============================================================================
# Build
# =============================================================================
.PHONY: build
build: ts-build                                     ## Build optimized release binaries + native extension + TS client
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@(cd src/rs && $(if $(PYO3_PYTHON),PYO3_PYTHON="$(PYO3_PYTHON)",) cargo build --workspace $(WORKSPACE_EXCLUDES) --release --features vertebra-http/python,vertebra-http/tls,vertebra-http/compression,vertebra-http/http3)
	@uv run --no-sync maturin develop --uv -r
	@uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-http/Cargo.toml
	@set -euo pipefail$(_NL)$(foreach ext,$(EXTENSIONS),uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-$(ext)/Cargo.toml$(_NL))
	@uv build
	@echo "${OK} Build complete"

.PHONY: build-pgo
build-pgo: ts-build                                 ## Build PGO-optimized release server and PyO3 extensions (two-phase or PROFDATA=<path>)
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@if [ -n "$${PROFDATA:-}" ]; then \
		uv run --no-sync python -m tools.pgo.rust_pgo --profdata "$$PROFDATA" --use-existing; \
	else \
		uv run --no-sync python -m tools.pgo.rust_pgo; \
	fi
	@echo "${OK} PGO build complete"


# =============================================================================
# Test
# =============================================================================
define rust_test_env
	py_extra_paths="$(CURDIR)/src/py"
	if [ -n "$${PYO3_PYTHON:-}" ] && [ -x "$${PYO3_PYTHON}" ]; then
		py_home="$$("$${PYO3_PYTHON}" -c 'import sys; print(sys.base_prefix)')"
		py_site="$$("$${PYO3_PYTHON}" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
		py_libdir="$$("$${PYO3_PYTHON}" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR") or "")')"
		py_bin="$$(realpath "$${PYO3_PYTHON}")"
		if [ -n "$${py_site}" ]; then
			py_extra_paths="$${py_extra_paths}:$${py_site}"
		fi
		if [ -n "$${py_libdir}" ]; then
			export LD_LIBRARY_PATH="$${py_libdir}$${LD_LIBRARY_PATH:+:$${LD_LIBRARY_PATH}}"
			export DYLD_FALLBACK_LIBRARY_PATH="$${py_libdir}$${DYLD_FALLBACK_LIBRARY_PATH:+:$${DYLD_FALLBACK_LIBRARY_PATH}}"
		fi
		export PYTHONHOME="$${py_home}"
		export PYO3_PYTHON="$${py_bin}"
	fi
	export PYTHONPATH="$${py_extra_paths}$${PYTHONPATH:+:$${PYTHONPATH}}"
endef

define rust_test_run_nextest
	cargo nextest run --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server --no-fail-fast
	cargo test --doc --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server
	cargo nextest run -p vertebra-http --features tls,compression --lib config::tests
	cargo nextest run -p vertebra-http --features tls,compression --test it test_run_with_listener_fails_loud_without_http3_feature
endef

define rust_test_run_cargo
	cargo test --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server
	cargo test -p vertebra-http --features tls,compression --lib config::tests
	cargo test -p vertebra-http --features tls,compression --test it test_run_with_listener_fails_loud_without_http3_feature
endef

.PHONY: rs-test
rs-test:                                            ## Run Rust tests (all features + non-http3 fail-loud check; RS_TEST_RUNNER=auto|nextest|cargo)
ifeq ($(strip $(RS_TEST_RUNNER)),cargo)
	@rm -rf /dev/shm/test-* /dev/shm/*vertebra* 2>/dev/null || true
	if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	$(rust_test_env)
	cd src/rs
	$(rust_test_run_cargo)
	echo "${OK} Rust tests passed"
else ifeq ($(strip $(RS_TEST_RUNNER)),nextest)
	@rm -rf /dev/shm/test-* /dev/shm/*vertebra* 2>/dev/null || true
	if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	if ! command -v cargo-nextest >/dev/null 2>&1; then
		echo "${ERROR} RS_TEST_RUNNER=nextest requires cargo-nextest (install with 'cargo install cargo-nextest' or pass RS_TEST_RUNNER=cargo)" >&2
		exit 1
	fi
	$(rust_test_env)
	cd src/rs
	$(rust_test_run_nextest)
	echo "${OK} Rust tests passed"
else ifeq ($(strip $(RS_TEST_RUNNER)),auto)
	@rm -rf /dev/shm/test-* /dev/shm/*vertebra* 2>/dev/null || true
	if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	$(rust_test_env)
	cd src/rs
	if command -v cargo-nextest >/dev/null 2>&1; then
		$(rust_test_run_nextest)
	else
		$(rust_test_run_cargo)
	fi
	echo "${OK} Rust tests passed"
else
	@echo "${ERROR} Invalid RS_TEST_RUNNER='$(RS_TEST_RUNNER)'. Expected one of: auto, nextest, cargo" >&2
	exit 2
endif

.PHONY: py-test
py-test:                                            ## Run Python tests in 3 parallel stages against already-built native extensions
	@uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/unit -q
	@uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/integration/server src/py/tests/integration/agent src/py/tests/integration/framework -q
	@uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/integration/db src/py/tests/integration/extensions src/py/tests/integration/embeddings -q
	@echo "${OK} Python tests passed"

.PHONY: stubtest
stubtest:                                           ## Check native extension .pyi stubs against already-built extensions
	@uv run --no-sync python -c 'import importlib.util, sys; missing = [m for m in sys.argv[1:] if importlib.util.find_spec(m) is None]; sys.exit(f"Missing native extensions: {missing}") if missing else None' $(STUBTEST_MODULES)
	@uv run --no-sync python -m mypy.stubtest $(STUBTEST_MODULES)

.PHONY: dev-ext
dev-ext:                                            ## Build one native extension in debug mode (EXT=<core|server|bundler|storage|mysql|...>)
ifeq ($(strip $(EXT)),)
	@echo "EXT is required: core server $(EXTENSIONS)" >&2; exit 2
else ifeq ($(strip $(EXT)),core)
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@uv run --no-sync maturin develop --uv
else ifeq ($(strip $(EXT)),server)
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@uv run --no-sync maturin develop --uv -m src/rs/vertebra-http/Cargo.toml
else
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@uv run --no-sync maturin develop --uv -m src/rs/vertebra-$(strip $(EXT))/Cargo.toml$(if $(DEV_EXT_FLAGS_$(strip $(EXT))), $(DEV_EXT_FLAGS_$(strip $(EXT))))
endif

.PHONY: db-conformance
db-conformance:                                     ## Run live zero-skip conformance lane (ENGINE=duckdb|mysql|mariadb|mssql|oracle|redis|sqlite|valkey|mongodb|db2|sybase|cockroachdb|bigquery|spanner [VERSION=<v>])
ifeq ($(strip $(ENGINE)),)
	@echo "ENGINE is required: duckdb, mysql, mariadb, mssql, oracle, redis, sqlite, valkey, mongodb, db2, sybase, cockroachdb, bigquery, spanner" >&2; exit 2
else
	@export VERTEBRA_CONFORMANCE_DOCKER=1 \
		VERTEBRA_CONFORMANCE_ENGINES=$(strip $(ENGINE))$(if $(strip $(VERSION)), \
		VERTEBRA_CONFORMANCE_$(shell printf '%s' '$(strip $(ENGINE))' | tr '[:lower:]' '[:upper:]')_VERSION=$(strip $(VERSION)))$(if $(filter duckdb,$(strip $(ENGINE))), \
		VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS=1); \
	uv run --no-sync pytest src/py/tests/integration/db src/py/tests/integration/extensions -v -rs
endif

.PHONY: live-cloud-test
live-cloud-test:                                    ## Run opt-in live cloud and GCP integration tests
	@uv run --no-sync pytest -m "live_cloud or live_gcp" -rs -v

TEST_ENGINES := sqlite duckdb mysql mssql oracle postgres redis valkey databricks mongodb db2 sybase bigquery spanner datafusion
SQLSPEC_ADAPTER_CONTRACTS := src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_stores_contract.py
SA_DIALECT_MATRIX := src/py/tests/unit/extensions/sqlalchemy/test_dialect_compilation_matrix.py

ENGINE_RS_ARGS_sqlite := -p vertebra-sqlite --locked
ENGINE_STUB_sqlite := vertebra.db.adapters.sqlite._native
ENGINE_PY_PATHS_sqlite := src/py/tests/unit/db/adapters/sqlite $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite*.py)
ENGINE_PY_SHARED_sqlite := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_sqlite := sqlite

ENGINE_RS_ARGS_duckdb := -p vertebra-duckdb --locked
ENGINE_STUB_duckdb := vertebra.db.adapters.duckdb._native
ENGINE_PY_PATHS_duckdb := src/py/tests/unit/db/adapters/duckdb $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb*.py) src/py/tests/unit/extensions/django/test_duckdb_backend.py src/py/tests/integration/db/test_duckdb_native.py
ENGINE_PY_SHARED_duckdb := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_duckdb := duckdb

ENGINE_RS_ARGS_mysql := -p vertebra-mysql -p vertebra-db --features gcp,vertebra-mysql/test-server
ENGINE_STUB_mysql := vertebra.db.adapters.mysql._native
ENGINE_PY_PATHS_mysql := src/py/tests/unit/db/adapters/mysql $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_mysql*.py) src/py/tests/integration/db/test_mysql_native.py
ENGINE_PY_SHARED_mysql := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_mysql := mysql

ENGINE_RS_ARGS_mssql := -p vertebra-mssql --locked
ENGINE_STUB_mssql := vertebra.db.adapters.mssql._native
ENGINE_PY_PATHS_mssql := src/py/tests/unit/db/adapters/mssql $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_mssql*.py) src/py/tests/unit/extensions/django/test_mssql_backend.py src/py/tests/integration/db/test_mssql_native.py
ENGINE_PY_SHARED_mssql := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_mssql := mssql

ENGINE_RS_ARGS_oracle := -p vertebra-oracle --locked
ENGINE_STUB_oracle := vertebra.db.adapters.oracle._native
ENGINE_PY_PATHS_oracle := src/py/tests/unit/db/adapters/oracle $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_oracle*.py) src/py/tests/integration/db/test_oracle_native.py
ENGINE_PY_SHARED_oracle := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py
ENGINE_PY_FILTER_oracle := oracle

ENGINE_RS_ARGS_postgres := -p vertebra-postgres --locked
ENGINE_RS_PY_ENV_postgres := 1
ENGINE_STUB_postgres := vertebra.db.adapters.postgres._native
ENGINE_PY_PATHS_postgres := src/py/tests/unit/db/adapters/postgres $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_postgres*.py)
ENGINE_PY_SHARED_postgres := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py
ENGINE_PY_FILTER_postgres := postgres

ENGINE_RS_ARGS_redis := -p vertebra-resp -p vertebra-redis --locked
ENGINE_STUB_redis := vertebra.db.adapters.redis._native
ENGINE_PY_PATHS_redis := src/py/tests/unit/db/adapters/redis_valkey
ENGINE_PY_SHARED_redis := src/py/tests/unit/db/test_optional_driver_wheels.py $(wildcard src/py/tests/unit/framework/test_queue_*.py src/py/tests/unit/framework/test_channels.py) src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_redis := redis and not docker

ENGINE_RS_ARGS_valkey := -p vertebra-resp -p vertebra-valkey --locked
ENGINE_STUB_valkey := vertebra.db.adapters.valkey._native
ENGINE_PY_PATHS_valkey := src/py/tests/unit/db/adapters/redis_valkey
ENGINE_PY_SHARED_valkey := src/py/tests/unit/db/test_optional_driver_wheels.py $(wildcard src/py/tests/unit/framework/test_queue_*.py src/py/tests/unit/framework/test_channels.py) src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_valkey := valkey and not docker

ENGINE_RS_ARGS_databricks := -p vertebra-databricks --locked
ENGINE_STUB_databricks := vertebra.db.adapters.databricks._native
ENGINE_PY_PATHS_databricks := src/py/tests/unit/db/adapters/databricks $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_databricks*.py) src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py
ENGINE_PY_SHARED_databricks := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/db/test_optional_driver_wheels.py
ENGINE_PY_FILTER_databricks := databricks

ENGINE_RS_ARGS_mongodb := -p vertebra-mongodb --locked
ENGINE_STUB_mongodb := vertebra.db.adapters.mongodb._native
ENGINE_PY_PATHS_mongodb := src/py/tests/unit/db/adapters/mongodb
ENGINE_PY_SHARED_mongodb := src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_mongodb := mongodb or document

ENGINE_RS_ARGS_db2 := -p vertebra-db2 --locked
ENGINE_STUB_db2 := vertebra.db.adapters.db2._native
ENGINE_PY_PATHS_db2 := src/py/tests/unit/db/adapters/db2 $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_db2*.py) src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py
ENGINE_PY_SHARED_db2 := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/db/test_optional_driver_wheels.py
ENGINE_PY_FILTER_db2 := db2

ENGINE_RS_ARGS_sybase := -p vertebra-sybase --locked
ENGINE_STUB_sybase := vertebra.db.adapters.sybase._native
ENGINE_PY_PATHS_sybase := src/py/tests/unit/db/adapters/sybase $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_sybase*.py) src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py src/py/tests/integration/db/test_sybase_native.py
ENGINE_PY_SHARED_sybase := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_driver_conformance.py
ENGINE_PY_FILTER_sybase := sybase

ENGINE_RS_ARGS_bigquery := -p vertebra-bigquery --locked
ENGINE_STUB_bigquery := vertebra.db.adapters.bigquery._native
ENGINE_PY_PATHS_bigquery := src/py/tests/unit/db/adapters/bigquery $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery*.py) src/py/tests/unit/extensions/django/test_bigquery_backend.py
ENGINE_PY_SHARED_bigquery := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py
ENGINE_PY_FILTER_bigquery := bigquery

ENGINE_RS_ARGS_spanner := -p vertebra-spanner --locked
ENGINE_STUB_spanner := vertebra.db.adapters.spanner._native
ENGINE_PY_PATHS_spanner := src/py/tests/unit/db/adapters/spanner $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_spanner*.py) src/py/tests/unit/extensions/django/test_spanner_backend.py
ENGINE_PY_SHARED_spanner := $(SQLSPEC_ADAPTER_CONTRACTS) src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py $(SA_DIALECT_MATRIX) src/py/tests/unit/db/test_optional_driver_wheels.py
ENGINE_PY_FILTER_spanner := spanner

ENGINE_PY_PATHS_datafusion := src/py/tests/unit/db/adapters/datafusion $(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion*.py)
ENGINE_PY_SHARED_datafusion := $(SQLSPEC_ADAPTER_CONTRACTS)
ENGINE_PY_FILTER_datafusion := datafusion

.PHONY: $(addsuffix -test,$(TEST_ENGINES))
$(addsuffix -test,$(TEST_ENGINES)): %-test: ## Run per-engine Rust, stubtest, and Python suites (ENGINE-test)
	@set -euo pipefail
	$(if $(strip $(ENGINE_RS_ARGS_$*)),if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi$(_NL)$(if $(filter 1,$(ENGINE_RS_PY_ENV_$*)),($(_NL)$(rust_test_env)$(_NL)cd src/rs && cargo test $(ENGINE_RS_ARGS_$*)$(_NL)),(cd src/rs && cargo test $(ENGINE_RS_ARGS_$*))))
	$(if $(strip $(ENGINE_STUB_$*)),uv run --no-sync python -m mypy.stubtest $(ENGINE_STUB_$*))
	$(if $(strip $(ENGINE_PY_PATHS_$*)),uv run --no-sync pytest -n auto --dist loadscope $(ENGINE_PY_PATHS_$*) -q --tb=short)
	$(if $(strip $(ENGINE_PY_SHARED_$*)),uv run --no-sync pytest -n auto --dist loadscope $(ENGINE_PY_SHARED_$*) -k "$(ENGINE_PY_FILTER_$*)" -q --tb=short)
	@echo "${OK} $* tests passed"

.PHONY: core-wheel-check
core-wheel-check:                                   ## Build lean vertebra-core wheel and verify slim core isolation
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@rm -rf /tmp/vtb-core-wheel /tmp/vtb-core-smoke-venv
	@uv build . --wheel --no-build-isolation --out-dir /tmp/vtb-core-wheel
	@PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/verify_wheels.py --package core --wheel-dir /tmp/vtb-core-wheel
	@uv venv --python 3.12 /tmp/vtb-core-smoke-venv
	@uv pip install --python /tmp/vtb-core-smoke-venv/bin/python /tmp/vtb-core-wheel/vertebra_core-*.whl
	@if /tmp/vtb-core-smoke-venv/bin/vtb --help >/dev/null 2>&1; then echo "${ERROR} Expected vtb to fail without vertebra-server"; exit 1; fi
	@rm -rf /tmp/vtb-core-wheel /tmp/vtb-core-smoke-venv
	@echo "${OK} Core wheel isolation verified"

.PHONY: server-wheel-check
server-wheel-check:                                 ## Build vertebra-core + vertebra-server wheels and smoke test vtb run
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@rm -rf /tmp/vtb-server-wheel /tmp/vtb-server-smoke-venv /tmp/vtb-server-smoke-app
	@uv build . --wheel --no-build-isolation --out-dir /tmp/vtb-server-wheel
	@uv build src/rs/vertebra-http --wheel --no-build-isolation --out-dir /tmp/vtb-server-wheel
	@PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/verify_wheels.py --package server --wheel-dir /tmp/vtb-server-wheel
	@uv venv --python 3.12 /tmp/vtb-server-smoke-venv
	@uv pip install --python /tmp/vtb-server-smoke-venv/bin/python /tmp/vtb-server-wheel/vertebra_core-*.whl /tmp/vtb-server-wheel/vertebra_server-*.whl
	@uv run --no-sync python tools/scripts/smoke_vtb_run.py --vtb /tmp/vtb-server-smoke-venv/bin/vtb --workdir /tmp/vtb-server-smoke-app
	@rm -rf /tmp/vtb-server-wheel /tmp/vtb-server-smoke-venv /tmp/vtb-server-smoke-app
	@echo "${OK} Server wheel and vtb run smoke verified"

.PHONY: $(addsuffix -wheel-check,$(EXTENSIONS))
$(addsuffix -wheel-check,$(EXTENSIONS)): %-wheel-check: ## Build and verify one companion wheel (PKG-wheel-check)
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/verify_wheels.py --package $*
	@echo "${OK} vertebra-$* wheel isolation verified"

.PHONY: test
test: rs-test py-test ts-test                       ## Run all tests (Rust, Python, TypeScript)
	@echo "${OK} All tests passed"

.PHONY: coverage
coverage:                                           ## Run Python tests with branch coverage report and enforce thresholds
	@rm -rf .coverage .coverage.* coverage.xml coverage.json htmlcov
	@uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/unit --cov --cov-report= --cov-fail-under=0 --quiet
	@uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/integration/server src/py/tests/integration/agent src/py/tests/integration/framework --cov --cov-append --cov-report= --cov-fail-under=0 --quiet
	@uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/integration/db src/py/tests/integration/extensions src/py/tests/integration/embeddings --cov --cov-append --cov-report= --cov-fail-under=0 --quiet
	@for f in .coverage.*; do if [ -e "$$f" ]; then uv run --no-sync coverage combine --append; break; fi; done
	@uv run --no-sync coverage xml -i
	@uv run --no-sync coverage json -i -o coverage.json
	@uv run --no-sync coverage html -i
	@uv run --no-sync coverage report -i
	@uv run --no-sync python tools/scripts/check_coverage_thresholds.py \
		--python-json coverage.json \
		--min-line 85 \
		--min-branch 71 \
		--strict-path src/py/vertebra/extensions/sqlspec/driver:90 \
		--strict-path src/py/vertebra/extensions/sqlspec/native.py:90
	@echo "${OK} Coverage report: htmlcov/index.html"

RS_CRATE_MIN_LINES := \
	vertebra-resp:65 \
	vertebra-mssql:64 \
	vertebra-db2:62 \
	vertebra-duckdb:60 \
	vertebra-mysql:58 \
	vertebra-sqlite:58 \
	vertebra-bigquery:56 \
	vertebra-postgres:56 \
	vertebra-spanner:56 \
	vertebra-py:54 \
	vertebra-oracle:49 \
	vertebra-redis:0 \
	vertebra-valkey:0

.PHONY: rs-coverage
rs-coverage:                                        ## Run Rust workspace coverage (cargo-llvm-cov) and enforce crate thresholds
	@rm -rf /dev/shm/test-* /dev/shm/*vertebra* lcov.info 2>/dev/null || true
	if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	if ! command -v cargo-llvm-cov >/dev/null 2>&1; then
		echo "${ERROR} rs-coverage requires cargo-llvm-cov (install with 'cargo install cargo-llvm-cov' or use 'taiki-e/install-action' in CI)" >&2
		exit 1
	fi
	(
		$(rust_test_env)
		if command -v cargo-nextest >/dev/null 2>&1; then
			NEXTEST_HIDE_PROGRESS_BAR="$${NEXTEST_HIDE_PROGRESS_BAR:-1}" NEXTEST_FAILURE_OUTPUT="$${NEXTEST_FAILURE_OUTPUT:-immediate-final}" cargo llvm-cov nextest --manifest-path src/rs/Cargo.toml --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server --no-fail-fast --lcov --output-path lcov.info
		else
			cargo llvm-cov --manifest-path src/rs/Cargo.toml --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server --no-fail-fast --lcov --output-path lcov.info
		fi
	)
	uv run --no-sync python tools/scripts/check_coverage_thresholds.py \
		--rust-lcov lcov.info \
		--min-crate-line $${RS_MIN_CRATE_LINE:-70} \
		$(addprefix --crate-min-line ,$(RS_CRATE_MIN_LINES))
	echo "${OK} Rust coverage report: lcov.info"


# =============================================================================
# Lint & Format
# =============================================================================
.PHONY: _lint-fix
_lint-fix: ts-lint
	@echo "${INFO} Type-checking TS package (tsc)..."
	@(cd src/ts/vertebra-client && bun run typecheck)
	@echo "${INFO} Linting and fixing Python (Ruff)..."
	@uv run --no-sync ruff check --fix --unsafe-fixes $(PY_LINT_PATHS)
	@uv run --no-sync ruff format $(PY_LINT_PATHS)
	@echo "${INFO} Linting and fixing Rust (Fmt & Clippy)..."
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@(cd src/rs && cargo fmt --all)
	@(cd src/rs && (cargo clippy --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -- -D warnings || cargo clippy --fix --allow-dirty --allow-staged --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -- -D warnings))
	@echo "${INFO} Running type checks (Mypy & Pyright)..."
	@uv run --no-sync mypy
	@uv run --no-sync pyright --threads
	@echo "${INFO} Checking optional extras parity and package metadata..."
	@uv run --no-sync python tools/scripts/check_extras.py
	@uv run --no-sync python tools/scripts/check_package_metadata.py

.PHONY: lint
lint: _lint-fix stubtest review-check               ## Format and lint everything with auto-fixes (Python, Rust, TS, review setup)
	@echo "${OK} Lint complete"

.PHONY: lint-ts
lint-ts:                                            ## Check TypeScript formatting, lint, and types (Biome & tsc)
	@echo "${INFO} Checking TS package (Biome & tsc)..."
	@(cd src/ts/vertebra-client && bun run lint && bun run typecheck)

.PHONY: lint-py
lint-py:                                            ## Check Python lint, format, types, extras, and package metadata without mutating files
	@echo "${INFO} Checking Python (Ruff, Mypy, Pyright, extras & metadata)..."
	@uv run --no-sync ruff check $(PY_LINT_PATHS)
	@uv run --no-sync ruff format --check $(PY_LINT_PATHS)
	@uv run --no-sync mypy
	@uv run --no-sync pyright --threads
	@uv run --no-sync python tools/scripts/check_extras.py
	@uv run --no-sync python tools/scripts/check_package_metadata.py

.PHONY: lint-rs
lint-rs:                                            ## Check Rust formatting and Clippy warnings without mutating files
	@echo "${INFO} Checking Rust (Fmt & Clippy)..."
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@(cd src/rs && cargo fmt --all -- --check)
	@(cd src/rs && cargo clippy --workspace --all-targets --features tls,http3,compression,gcp,vertebra-mysql/test-server -- -D warnings)

.PHONY: lint-all
lint-all: lint-ts lint-py stubtest lint-rs          ## Check formatting, linting, and types without mutating files (CI)
	@echo "${OK} All lint checks passed"

.PHONY: review-check
review-check:                                       ## Validate agentic review setup, skills, and manifests
	@uv run --no-sync python -m tools.scripts.review_setup validate

.PHONY: review-route
review-route:                                       ## Route changed files to owning review areas and shards
	@BASE=$${BASE:-origin/main}; uv run --no-sync python -m tools.scripts.review_setup route --base "$$BASE"

.PHONY: check
check: dev lint rs-test ts-test coverage            ## Everything: build dev extensions, lint, Rust and TS tests, Python coverage


# =============================================================================
# Documentation
# =============================================================================
.PHONY: docs-clean
docs-clean:                                         ## Remove built documentation and Zensical cache
	@rm -rf site .cache
	@echo "${OK} Docs clean"

.PHONY: docs
docs: docs-clean                                    ## Build and verify Zensical documentation
	@echo "${INFO} Building documentation (Zensical)..."
	@PYTHONPATH="src/py:." uv run --no-sync python -m tools.docs.scan_public_docstrings --check-leaks --check-overloads --check-typeddicts --stage-inventory-cache /tmp/vertebra-mkdocs-cache src/py/vertebra
	@PYTHONPATH="src/py:." uv run --no-sync python -m tools.docs.render_diagrams --check
	@PYTHONPATH="src/py:." uv run --no-sync python -m tools.docs.generate_cli_docs --check
	@XDG_CACHE_HOME="/tmp/vertebra-mkdocs-cache" PYTHONPATH="src/py:." uv run --no-sync zensical build --clean
	@PYTHONPATH="src/py:." uv run --no-sync python -m tools.docs.postbuild --site-dir site --docs-dir docs --zensical-config zensical.toml --rust-doc-dir "$(CARGO_TARGET_DIR)/doc"
	@PYTHONPATH="src/py:." uv run --no-sync python -m tools.docs.verify_docs_artifacts --site-dir site
	@echo "${OK} Documentation built and verified in site/"

.PHONY: docs-serve
docs-serve: docs                                    ## Build and serve documentation locally
	@XDG_CACHE_HOME="/tmp/vertebra-mkdocs-cache" PYTHONPATH="src/py:." uv run --no-sync zensical serve --dev-addr 127.0.0.1:8000

.PHONY: docs-check
docs-check: docs                                    ## Build docs and verify live zensical serve HTTP 200
	@echo "${INFO} Verifying zensical serve..."
	@set -euo pipefail; \
	server_log="$$(mktemp)"; \
	server_pid=""; \
	cleanup() { \
		if [ -n "$$server_pid" ] && kill -0 "$$server_pid" 2>/dev/null; then \
			kill "$$server_pid" 2>/dev/null || true; \
			wait "$$server_pid" 2>/dev/null || true; \
		fi; \
		rm -f "$$server_log"; \
	}; \
	trap cleanup EXIT INT TERM; \
	PYTHONPATH="src/py:." uv run --no-sync zensical serve --dev-addr 127.0.0.1:8000 >"$$server_log" 2>&1 & \
	server_pid="$$!"; \
	for _ in $$(seq 1 50); do \
		if curl --silent --show-error --fail http://127.0.0.1:8000/ >/dev/null 2>&1 || curl --silent --show-error --fail http://127.0.0.1:8000/vertebra/ >/dev/null 2>&1; then \
			echo "${OK} Docs server responded with HTTP 200"; \
			exit 0; \
		fi; \
		if ! kill -0 "$$server_pid" 2>/dev/null; then \
			cat "$$server_log" >&2; \
			exit 1; \
		fi; \
		sleep 0.2; \
	done; \
	cat "$$server_log" >&2; \
	exit 1

.PHONY: docs-rust
docs-rust:                                          ## Build Rust workspace rustdoc and copy into site/rustdoc/ if site/ exists
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@cargo doc --manifest-path src/rs/Cargo.toml --workspace --no-deps
	@if [ -d "site" ] && [ -d "$(CARGO_TARGET_DIR)/doc" ]; then \
		rm -rf site/rustdoc && cp -R "$(CARGO_TARGET_DIR)/doc" site/rustdoc; \
	elif [ -d "site" ] && [ -d "src/rs/target/doc" ]; then \
		rm -rf site/rustdoc && cp -R src/rs/target/doc site/rustdoc; \
	fi
	@echo "${OK} Rust documentation built"


# =============================================================================
# Benchmarks
# =============================================================================
.PHONY: bench-tools
bench-tools:                                        ## Check and install missing benchmark load drivers (oha, h2load, ghz, k6) on demand
	@echo "${INFO} Checking benchmark load-driver binaries..."
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi; \
	missing=0; \
	if command -v oha >/dev/null 2>&1; then \
		echo "${OK} oha already installed ($$(command -v oha))"; \
	elif command -v cargo >/dev/null 2>&1; then \
		echo "${INFO} Installing oha via cargo..."; \
		cargo install --locked oha; \
	else \
		echo "${WARN} oha missing: install Rust/cargo and run 'cargo install --locked oha' or download from https://github.com/hatoo/oha/releases"; \
		missing=1; \
	fi; \
	if command -v h2load >/dev/null 2>&1; then \
		echo "${OK} h2load already installed ($$(command -v h2load))"; \
	elif command -v brew >/dev/null 2>&1; then \
		echo "${INFO} Installing nghttp2 (h2load) via Homebrew..."; \
		brew install nghttp2; \
	else \
		echo "${WARN} h2load missing: install with 'sudo apt-get install -y nghttp2-client' (Debian/Ubuntu) or 'brew install nghttp2' (macOS)"; \
		missing=1; \
	fi; \
	if command -v ghz >/dev/null 2>&1; then \
		echo "${OK} ghz already installed ($$(command -v ghz))"; \
	elif command -v brew >/dev/null 2>&1; then \
		echo "${INFO} Installing ghz via Homebrew..."; \
		brew install ghz; \
	elif command -v go >/dev/null 2>&1; then \
		echo "${INFO} Installing ghz via go install..."; \
		go install github.com/bojand/ghz/cmd/ghz@latest; \
	else \
		echo "${WARN} ghz missing: download a release binary from https://github.com/bojand/ghz/releases or run 'go install github.com/bojand/ghz/cmd/ghz@latest'"; \
		missing=1; \
	fi; \
	if command -v k6 >/dev/null 2>&1; then \
		echo "${OK} k6 already installed ($$(command -v k6))"; \
	elif command -v brew >/dev/null 2>&1; then \
		echo "${INFO} Installing k6 via Homebrew..."; \
		brew install k6; \
	else \
		echo "${WARN} k6 missing: install from https://grafana.com/docs/k6/latest/set-up/install-k6/ or run via Docker (grafana/k6:latest)"; \
		missing=1; \
	fi; \
	if [ "$$missing" -eq 0 ]; then \
		echo "${OK} All benchmark load drivers are available"; \
	else \
		echo "${WARN} Some benchmark load drivers require manual package installation or Docker fallback"; \
	fi

.PHONY: bench-run
bench-run:                                          ## Run benchmarks without rebuilding release artifacts
	@echo "${INFO} Running benchmarks..."
	@uv run --no-sync --group bench python -m tools.benchmarks run \
		-t $${TARGETS:-vtb} \
		-s $${SCENARIOS:-default} \
		$${BENCH_ARGS:-}
	@echo "${OK} Benchmarks complete"

.PHONY: bench-all-run
bench-all-run:                                      ## Run ALL benchmarks without rebuilding release artifacts
	@echo "${INFO} Running full benchmark suite..."
	@uv run --no-sync --group bench python -m tools.benchmarks run \
		-t all \
		-s full \
		$${BENCH_ARGS:-}
	@echo "${OK} Full benchmarks complete"

.PHONY: bench
bench: build bench-run                              ## Run benchmarks (use TARGETS= and SCENARIOS= to customize)

.PHONY: bench-all
bench-all: build bench-all-run                      ## Run ALL benchmarks (all targets, all scenarios)

.PHONY: bench-ft
bench-ft:                                           ## Benchmark with free-threaded Python (FT_PYTHON=3.15t fallback 3.14t)
	FT_PY="$${FT_PYTHON:-3.15t}"
	if ! uv python find "$$FT_PY" >/dev/null 2>&1 && ! uv python install "$$FT_PY"; then
		[ -z "$${FT_PYTHON:-}" ] || exit 1
		FT_PY=3.14t
		uv python install "$$FT_PY"
	fi
	ft_interpreter=$$(uv python find "$$FT_PY")
	"$$ft_interpreter" -c 'import sys, sysconfig; sysconfig.get_config_var("Py_GIL_DISABLED") or sys.exit("FT_PYTHON requires a free-threaded interpreter")'
	echo "${INFO} Preparing .venv-ft with $$FT_PY dependencies..."
	UV_PROJECT_ENVIRONMENT=.venv-ft uv sync --locked --python "$$ft_interpreter" --no-dev --no-install-project
	echo "${INFO} Building server binary linked against $$FT_PY..."
	if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	PYO3_PYTHON="$$ft_interpreter" cargo build --locked --manifest-path src/rs/Cargo.toml \
		-p vertebra-http --bin vertebra-server --release --target-dir src/rs/target-ft
	echo "${INFO} Running free-threaded benchmarks ($$FT_PY)..."
	FT_PYTHON="$$FT_PY" uv run --no-sync --group bench python -m tools.benchmarks run -t freethreaded -s $${SCENARIOS:-multiworker} $${BENCH_ARGS:-}
	@echo "${OK} Free-threaded benchmarks complete"

.PHONY: bench-report
bench-report:                                       ## Show latest benchmark report
	@uv run --no-sync --group bench python -m tools.benchmarks report

.PHONY: bench-diff
bench-diff:                                         ## Compare latest benchmark run vs previous
	@uv run --no-sync --group bench python -m tools.benchmarks compare

.PHONY: rs-bench
rs-bench:                                           ## Run Rust Criterion benchmarks
	@mkdir -p "$(CARGO_TARGET_DIR)"
	@target_dir="$$(cd "$(CARGO_TARGET_DIR)" && pwd)"
	@touch "$$target_dir/.criterion-start"
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@cd src/rs && \
		CARGO_TARGET_DIR="$$target_dir" cargo bench -p vertebra-core --features compression --locked && \
		CARGO_TARGET_DIR="$$target_dir" cargo bench -p vertebra-http --features python,tls,http3,compression --bench server_throughput --bench static_serving --bench sse_hub --locked && \
		CARGO_TARGET_DIR="$$target_dir" cargo bench -p vertebra-postgres --bench postgres_native --locked

.PHONY: bench-micro
bench-micro:                                        ## Run Python micro-benchmarks
	@uv run --no-sync --group bench python -m tools.benchmarks.micro

.PHONY: bench-baseline
bench-baseline: rs-bench                            ## Record benchmark baseline (NAME=pre-refactor by default; BENCH_ARGS= to customize)
	@uv run --no-sync --group bench python -m tools.benchmarks.baseline record --name "$(NAME)" $${BENCH_ARGS:-}

.PHONY: _bench-check-pre
_bench-check-pre:
	@case " $${BENCH_ARGS:-} " in \
		*" --current "*|*" --current="*) ;; \
		*) if [ -d "tools/benchmarks/baselines/$(BASELINE)" ] && [ ! -d "tools/benchmarks/results/current" ]; then \
			echo "${ERROR} Baseline $(BASELINE) has supplemental reports; populate tools/benchmarks/results/current/ before running bench-check." >&2; \
			exit 1; \
		fi ;; \
	esac

.PHONY: bench-check
bench-check: _bench-check-pre rs-bench              ## Compare current benchmarks against baseline (BASELINE=pre-refactor; reads tools/benchmarks/results/current/ for supplemental reports)
	@uv run --no-sync --group bench python -m tools.benchmarks.baseline check --baseline "$(BASELINE)" $${BENCH_ARGS:-}

.PHONY: postgres-bench
postgres-bench:                                     ## Run Criterion postgres_native benches
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@cd src/rs && cargo bench -p vertebra-postgres --bench postgres_native --locked

.PHONY: postgres-bench-check
postgres-bench-check:                               ## Verify Criterion postgres_native benches execute in test mode
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@PYTHONPATH="$(CURDIR)/src/py" cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --bench postgres_native --locked
	@echo "${OK} PostgreSQL benchmark checks passed"

.PHONY: bench-pg-ablation
bench-pg-ablation: build                            ## Run PostgreSQL SHM ablation benchmarks (use BENCH_ARGS= to customize)
	@echo "${INFO} Running PostgreSQL SHM ablation benchmarks..."
	@uv run --no-sync --group bench --group postgres-bench python -m tools.benchmarks run -t pg-ablation -s http_arena_db $${BENCH_ARGS:-}
	@echo "${OK} PostgreSQL SHM ablation benchmarks complete"

.PHONY: bench-external-check
bench-external-check:                               ## Run per-entry mypy for external benchmark submissions
	@echo "${INFO} Type-checking external benchmark submission entries..."
	@for dir in $$(find tools/benchmarks/external -name '*.py' -not -path '*/.*' -exec dirname {} \; | sort -u); do \
		uv run --no-sync mypy "$$dir"/*.py; \
	done
	@echo "${OK} External benchmark checks passed"

# =============================================================================
# Release
# =============================================================================
.PHONY: release
release:                                             ## Bump a stable release (bump=patch|minor|major) or finalize the current pre-release (no bump)
	@$(MAKE) --no-print-directory _release-preflight
	@current="$$(uv run --no-sync bump-my-version show current_version)"
	@case "$(bump)" in
		patch|minor|major)
			echo "${INFO} Bumping $$current ($(bump))..."
			uv run --no-sync bump-my-version bump "$(bump)" ;;
		"")
			case "$$current" in
				*-*)
					echo "${INFO} Finalizing pre-release $$current as $${current%%-*}..."
					uv run --no-sync bump-my-version bump --new-version "$${current%%-*}" pre ;;
				*)
					echo "${ERROR} $$current is already stable. Usage: make release bump=patch|minor|major"
					exit 1 ;;
			esac ;;
		*)
			echo "${ERROR} Unknown bump '$(bump)'. Usage: make release bump=patch|minor|major"
			exit 1 ;;
	esac
	@$(MAKE) --no-print-directory _release-finish

.PHONY: pre-release
pre-release:                                         ## Start or advance a pre-release: make pre-release version=X.Y.Z-alpha.N
	@if ! [[ "$(version)" =~ ^[0-9]+\.[0-9]+\.[0-9]+-(alpha|beta|rc)\.[0-9]+$$ ]]; then
		echo "${ERROR} Usage: make pre-release version=X.Y.Z-(alpha|beta|rc).N"
		echo ""
		echo "Pre-release workflow:"
		echo "  1. Start alpha:     make pre-release version=0.4.0-alpha.1"
		echo "  2. Next alpha:      make pre-release version=0.4.0-alpha.2"
		echo "  3. Move to beta:    make pre-release version=0.4.0-beta.1"
		echo "  4. Move to rc:      make pre-release version=0.4.0-rc.1"
		echo "  5. Final release:   make release"
		exit 1
	fi
	@$(MAKE) --no-print-directory _release-preflight
	@echo "${INFO} Preparing pre-release $(version)..."
	@uv run --no-sync bump-my-version bump --new-version "$(version)" pre
	@$(MAKE) --no-print-directory _release-finish

.PHONY: _release-preflight
_release-preflight:
	@if [ "$$(git rev-parse --abbrev-ref HEAD)" = "main" ]; then
		echo "${ERROR} Releases are prepared on a branch and merged by pull request. Run: git switch -c release/next"
		exit 1
	fi
	@uv run --no-sync python tools/scripts/check_package_metadata.py

.PHONY: _release-finish
_release-finish:
	@if [ -f "$(RUST_ENV)" ]; then . "$(RUST_ENV)"; fi
	@uv lock --offline
	@cargo update -w --manifest-path src/rs/Cargo.toml --offline
	@$(MAKE) --no-print-directory docs
	@version="$$(uv run --no-sync bump-my-version show current_version)"
	@prerelease=""
	@case "$$version" in *-*) prerelease=" --prerelease" ;; esac
	@echo "${OK} Version bumped to $$version"
	@echo ""
	@echo "${INFO} Next steps:"
	@echo "  1. Add a '## $$version' section to CHANGELOG.md"
	@echo "  2. Commit: git commit -S -am 'chore(release): bump to v$$version'"
	@echo "  3. Push the branch and open a pull request"
	@echo "  4. After it merges, publish: gh release create v$$version --target main --generate-notes$$prerelease --title v$$version"
	@echo "     The Release workflow builds every wheel and publishes all 18 packages to PyPI"
