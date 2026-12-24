REPO_ROOT ?= $(realpath ..)
RUST_PROJECT_ROOT ?= $(REPO_ROOT)/rust
# The cargo profile directory of the Rust library every target links:
# $(RUST_PROJECT_ROOT)/target/$(PROFILE). The tests use the debug all-features
# build; the root's `build` passes release-cdylib, the library as it ships in
# the wheel (rust/Makefile `build-cdylib`: the platform verifier, no Mozilla
# bundle), and the benchmarks always link it.
PROFILE ?= debug
# The rust/Makefile target that builds that library: the shipped build
# (release-cdylib), the release all-features build (release) or the debug
# all-features build.
RUST_BUILD_TARGET = $(if $(filter release-cdylib,$(PROFILE)),build-cdylib,$(if $(filter release,$(PROFILE)),build-all-features,devel-build-all-features))
# The generated gRPC stubs, written under the Rust target dir, where
# rust/tests/common/backend_pool.rs and test/kafka_test_server.py look for them.
GRPC_NATIVE_DIR = $(RUST_PROJECT_ROOT)/target/grpc-native
GRPC_PROTO_DIR = $(RUST_PROJECT_ROOT)/multilanguage-test-server/proto
# The Kafka test server the broker-backed tests run, and its gRPC API.
TEST_SERVER_PROTO_DIR = $(REPO_ROOT)/tools/kafka-test-server/src/main/proto
ARCH := $(shell uname -m)

ifeq ($(ARCH),x86_64)
  # x86-64-v3 (Haswell+, ~2013): faster than baseline, portable across v3 hosts.
  CFLAGS_NATIVE = -march=x86-64-v3 -mtune=generic
else
  CFLAGS_NATIVE = -mtune=generic
endif
CFLAGS_EXTRA ?= $(CFLAGS_NATIVE)

# `$(call selected_run,<options> -- <command>)` runs the command only when the
# test selection (the file TEST_SELECTION names, see the root's
# `select-tests`) selects its section, and always when none applies;
# an argument `{}` stands for the selected tests. See `cargo xtask help`
# (`selected-run`). The subshell keeps the `cd`, which cargo needs to find the
# toolchain and the `xtask` alias, from leaking into the rest of the recipe.
selected_run = (cd $(RUST_PROJECT_ROOT) && cargo -q xtask selected-run -C $(CURDIR) $(1))

# Every target runs in the venv VENV_DIR, the repository's shared ../venv by
# default, which `venv` creates: its bin/ comes first on PATH, so `pip` and
# `python` below are the venv's. The interpreter that creates it is the one
# found before that.
VENV_DIR ?= $(REPO_ROOT)/venv
SYSTEM_PYTHON := $(shell command -v python3)
export VIRTUAL_ENV := $(VENV_DIR)
export PATH := $(VENV_DIR)/bin:$(PATH)

# The librdkafka venv of the benchmarks (venv-librdkafka below): the PyPI
# confluent-kafka client for the CLIENT_VERSION=2 baseline and for the
# librdkafka-backed helpers (topic recreation, end-of-run verification; see
# test/performance/librdkafka_helpers.py). It is separate from VENV_DIR because
# both packages install the top-level package `confluent_kafka`.
LIBRDKAFKA_VENV ?= $(REPO_ROOT)/venv-librdkafka
LIBRDKAFKA_PYTHON ?= $(LIBRDKAFKA_VENV)/bin/python

# Exported so that every `pip install` below, `.[dev]` included, compiles the
# extension against the Rust library of $(PROFILE), which `build` builds first.
export CONFLUENT_KAFKA_LIB_DIR = $(RUST_PROJECT_ROOT)/target/$(PROFILE)

.PHONY: venv venv-librdkafka rust-lib init build test test-except-grpc-arm test-no-broker \
	test-broker test-unit check verify \
	verify-except-grpc-arm verify-macos typecheck \
	check-static docs test-soak test-verifiable-clients test-integration test-integration-ssl \
	test-integration-sasl-ssl test-performance \
	consumer-perf-test producer-perf-test transactional-producer-perf-test \
	test-server-stubs grpc-native clean

# The second command is a one-time migration: master's `[dev]` extras once
# installed the PyPI confluent-kafka (librdkafka) into venv/, and it shares the
# top-level package `confluent_kafka` with this client. Leaving `[dev]` stops new
# installs but does not remove it from an existing venv, where it shadows the
# package (`cannot import name 'IllegalArgumentError' from 'confluent_kafka'`).
# This client's own distribution has the same name, so the PyPI one is recognized
# by its `cimpl` extension: removing ours would undo the install of `build` in
# every target that runs `venv` after it (`test-server-stubs`).
venv:
	[ -d $(VENV_DIR) ] || $(SYSTEM_PYTHON) -m venv $(VENV_DIR)
	@if $(VENV_DIR)/bin/python -m pip show -f confluent-kafka 2>/dev/null | grep -q 'confluent_kafka/cimpl'; then \
	  echo "Removing PyPI confluent-kafka from $(VENV_DIR) (it shadows confluent_kafka)"; \
	  $(VENV_DIR)/bin/python -m pip uninstall -y -q confluent-kafka; fi

venv-librdkafka:
	[ -d $(LIBRDKAFKA_VENV) ] || $(SYSTEM_PYTHON) -m venv $(LIBRDKAFKA_VENV)
	$(LIBRDKAFKA_PYTHON) -m pip install -q -r test/performance/requirements-librdkafka.txt

# The Rust library and its headers, built by rust/Makefile; a cargo no-op once
# they are current.
rust-lib:
	$(MAKE) -C $(RUST_PROJECT_ROOT) $(RUST_BUILD_TARGET)

# Development dependencies, for a fresh clone (the root `init`).
init: venv
	pip install .[dev]

build: venv rust-lib
	CFLAGS="$(CFLAGS_EXTRA)" pip install -e .

# The binding's tests; the checks that are not tests are `check` below.
# `test/integration` holds the broker-backed binding tests (a cluster of the
# Kafka test server): what the Java tests drive through a MockClient the binding
# cannot inject. They are not the gRPC multilanguage arm of `test-integration`
# below.
test: test-except-grpc-arm
	$(MAKE) test-integration

# Everything `test` runs except the gRPC multilanguage arm (`test-integration`):
# the tests that need no broker, then the broker-backed ones, as a recipe line so
# that under `make -j` the two never install into the venv at once.
test-except-grpc-arm: test-no-broker
	$(MAKE) test-broker

# The tests that need no broker: unit, soak and verifiable_clients.
test-no-broker: test-unit
	$(MAKE) test-soak
	$(MAKE) test-verifiable-clients

# The broker-backed binding tests (test/integration).
test-broker: build
	pip install .[dev] || pip install --no-dependencies .[dev]
	$(call selected_run,--section python.integration -- $(MAKE) -C $(CURDIR) test-server-stubs)
	$(call selected_run,--section python.integration --default test/integration -- python -m pytest {} -v)

# The Python gate: the tests, then the latency smoke run. The checks that are
# not tests are `check`, which CI runs in "check-python (Linux amd64)".
verify: test
	$(MAKE) test-performance

# `verify` without the gRPC multilanguage arm, which CI runs as two jobs:
# `test-no-broker`, and `test-broker test-performance`. CI runs the arm in
# "verify-python (Linux amd64) — plaintext gRPC arm" (`test-integration`), as it
# runs the ssl / sasl_ssl arms in jobs of their own.
verify-except-grpc-arm: test-except-grpc-arm
	$(MAKE) test-performance

# The macOS gate: the unit tests, then the gRPC multilanguage arm.
verify-macos: test-unit
	$(MAKE) test-integration

# Unit tests only (pytest test/unit).
test-unit: build
	pip install .[dev] || pip install --no-dependencies .[dev]
	$(call selected_run,--section python.unit --default test/unit -- python -m pytest {} -v)

# The binding's checks that are not tests: the type check and the static checks
# below. CI runs them in their own job, "check-python (Linux amd64)". `typecheck`
# runs after the dev extras are installed: mypy is one of them, and a fresh venv
# (CI) has it only from that step.
check: build
	pip install .[dev] || pip install --no-dependencies .[dev]
	$(MAKE) typecheck
	$(MAKE) check-static

# Static type check of the `confluent_kafka` package (CLAUDE.md, Python Binding
# Conventions, Tests and typing: `mypy --strict` over the package runs in
# `make verify`). It catches stub/implementation drift.
# `test/unit/test_typing.py` carries `typing.assert_type` assertions that
# machine-verify the `@overload` stubs and the generics inference, so it is type
# checked here too — a broken stub fails `make verify`. Like every target here it
# runs in the venv, where mypy and the built `_confluentkafka` extension live.
typecheck: venv
	$(call selected_run,--section python.typecheck -- python -m mypy --strict confluent_kafka test/unit/test_typing.py)

# Static checks (test/static): the check that _confluentkafka.c reaches the C
# API only through the `_err` twins of confluent_kafka_bindings.h, and the
# Py_BuildValue / PyArg_Parse* / PyObject_CallFunction format-arity scan of
# _confluentkafka.c. A format one unit short of its argument list compiles
# silently and reads a garbage pointer at run time, and for every admin RPC
# that Java's MockAdminClient leaves unsupported the affected drain's success
# path is unreachable from the test suite, so this defect class must be caught
# statically. They read source files
# only, so they need neither the Rust library nor the C extension built.
check-static: venv
	$(call selected_run,--section python.static --default test/static -- python -m pytest {} -v)

# The API reference (docs/, the `docs` extra): Sphinx autodoc over this source
# tree with the C extension mocked, so it needs neither the Rust library nor the
# C extension built. Signatures come from the stubs a type checker reads (a
# module's .pyi, a class's `if TYPE_CHECKING:` branch).
# -W fails the build on any warning, a signature showing MISSING included.
docs: venv
	python -m sphinx -W --keep-going -b html docs docs/_build/html

# Soak client unit tests (soak/test): the payload round-trip, the
# duplicate/gap accounting and the startup config validation. Pure logic, no
# broker and no container, so they belong in `test` above rather than alongside
# the broker-backed suites.
test-soak: venv
	$(call selected_run,--section python.soak --default soak/test -- python -m pytest {} -v)

# The system-test tools' tests (verifiable_clients/test): the throttler, the
# JSON events, the argument parsing, the loops over MockProducer and
# MockConsumer, and each script run against an unreachable broker. No broker
# and no container; they need the built extension. The tools are type checked
# as strictly as the package they use.
test-verifiable-clients: venv
	$(call selected_run,--section python.verifiable_clients -- python -m mypy --strict verifiable_clients)
	$(call selected_run,--section python.verifiable_clients --default verifiable_clients/test -- python -m pytest {} -v)

# The Python-backend arms of the multilanguage suite: generate the stubs of the
# sync and asyncio gRPC servers and build the Kafka test server, then run the
# `__grpc_python` tests of the Rust harness (the filter also matches
# `__grpc_python_async`), which runs all of them as child processes.
test-integration:
	$(call selected_run,--section python.grpc -- $(MAKE) -C $(CURDIR) grpc-native)
	$(call selected_run,--section python.grpc -- $(MAKE) -C $(RUST_PROJECT_ROOT) test-server)
	$(MAKE) -C $(RUST_PROJECT_ROOT) test-integration-grpc-python

# The same arms over the SSL / SASL_SSL listeners, which INTEGRATION_TEST_PROTOCOL
# selects (rust/tests/common/test_context.rs); the harness passes the matching
# TLS and SASL settings to the gRPC servers.
test-integration-ssl:
	INTEGRATION_TEST_PROTOCOL=ssl $(MAKE) test-integration
test-integration-sasl-ssl:
	INTEGRATION_TEST_PROTOCOL=sasl_ssl $(MAKE) test-integration

# A latency smoke run at a fixed low rate (100 rps, p99 budget), like the Rust
# perf tests, on the same library as the other tests. Kept out of `test`: it
# asserts latency budgets, so it is only meaningful on an otherwise-idle machine.
test-performance: build
	pip install .[dev] || pip install --no-dependencies .[dev]
	$(call selected_run,--section python.performance -- $(MAKE) -C $(CURDIR) test-server-stubs)
	$(call selected_run,--section python.performance --default test/performance -- python -m pytest {} -v)

# Env-driven consumer end-to-end latency benchmark (standalone). Mirrors
# rust/consumer-perf/compare/benchmark_e2e_latency.c. Needs a reachable broker
# via BOOTSTRAP_SERVERS; set KAFKA_BIN to a Kafka bin dir to self-spawn load
# (kafka-producer-perf-test.sh), otherwise runs consume-only. Select the
# backend with CLIENT_VERSION (3 = Rust binding, default; 2 = librdkafka
# baseline). Set ASYNC=True to drive the asyncio-native consumer of the
# selected backend (AsyncKafkaConsumer / confluent_kafka.aio.AIOConsumer)
# instead of the sync one. CLIENT_VERSION=2 runs in the librdkafka venv; the
# Rust run uses it only for CREATE_TOPIC. The benchmarks link the library as it
# ships (release-cdylib) and need the librdkafka venv.
consumer-perf-test producer-perf-test transactional-producer-perf-test: PROFILE = release-cdylib
consumer-perf-test: build venv-librdkafka
	@(if [ "$${CLIENT_VERSION:-3}" = "2" ]; then py=$(LIBRDKAFKA_PYTHON); else py=python; fi; \
	  LIBRDKAFKA_PYTHON=$(LIBRDKAFKA_PYTHON) $$py test/performance/consumer_performance_test.py)

# Env-driven producer performance benchmark (standalone). Same env-var
# contract as the Rust `producer-perf-test`; CLIENT_VERSION selects the backend
# as for consumer-perf-test. CLIENT_VERSION=2 runs in the librdkafka venv; the
# Rust run uses it only for CREATE_TOPIC / VERIFY_CONSUMED.
producer-perf-test: build venv-librdkafka
	@(if [ "$${CLIENT_VERSION:-3}" = "2" ]; then py=$(LIBRDKAFKA_PYTHON); else py=python; fi; \
	  LIBRDKAFKA_PYTHON=$(LIBRDKAFKA_PYTHON) $$py test/performance/producer_performance_test.py)

# Env-driven transactional producer performance benchmark (standalone). Same
# env-var contract as `producer-perf-test` plus the transaction knobs
# (RECORDS_PER_TRANSACTION, ABORT_RATE, NUM_TRANSACTIONAL_PRODUCERS,
# TRANSACTIONAL_ID, TXN_MODE, SOURCE_TOPIC). CLIENT_VERSION selects the backend
# as for producer-perf-test. Keep in sync with the other transactional producer
# performance tests.
transactional-producer-perf-test: build venv-librdkafka
	@(if [ "$${CLIENT_VERSION:-3}" = "2" ]; then py=$(LIBRDKAFKA_PYTHON); else py=python; fi; \
	  LIBRDKAFKA_PYTHON=$(LIBRDKAFKA_PYTHON) $$py test/performance/transactional_producer_performance_test.py)

# The Kafka test server and the Python stubs of its gRPC API, for the tests that
# need a broker.
test-server-stubs: venv
	$(MAKE) -C $(RUST_PROJECT_ROOT) test-server
	pip install -r requirements-grpc-tools.txt
	mkdir -p $(GRPC_NATIVE_DIR)/python
	python -m grpc_tools.protoc -I$(TEST_SERVER_PROTO_DIR) \
		--python_out=$(GRPC_NATIVE_DIR)/python --grpc_python_out=$(GRPC_NATIVE_DIR)/python \
		$(TEST_SERVER_PROTO_DIR)/kafka_test_server.proto

# Generated gRPC stubs of the Python arms: installs the gRPC packages into the
# venv and runs protoc. The versions are pinned in requirements-grpc{,-tools}.txt.
# The servers import the binding built here, hence `build`.
grpc-native: build
	pip install -r requirements-grpc-tools.txt
	mkdir -p $(GRPC_NATIVE_DIR)/python
	python -m grpc_tools.protoc -I$(GRPC_PROTO_DIR) \
		--python_out=$(GRPC_NATIVE_DIR)/python --grpc_python_out=$(GRPC_NATIVE_DIR)/python \
		$(GRPC_PROTO_DIR)/producer_service.proto $(GRPC_PROTO_DIR)/consumer_service.proto \
		$(GRPC_PROTO_DIR)/admin_service.proto $(GRPC_PROTO_DIR)/chaos_service.proto

clean:
	rm -rf build *.egg-info __pycache__ *.so producer_service_pb2*.py docs/_build docs/api
