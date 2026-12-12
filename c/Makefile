REPO_ROOT ?= $(realpath ..)
RUST_PROJECT_ROOT ?= $(REPO_ROOT)/rust
# The cargo profile directory of the Rust library every target links:
# $(RUST_PROJECT_ROOT)/target/$(RUST_PROFILE). The tests use the debug
# all-features build; the root's `build` passes release-cdylib, the library as
# it ships (rust/Makefile `build-cdylib`: the platform verifier, no Mozilla
# bundle), and the performance tests always link it, from a build directory
# of their own (PERF_BUILD_DIR).
RUST_PROFILE ?= debug
# The rust/Makefile target that builds that library: the shipped build
# (release-cdylib), the release all-features build (release) or the debug
# all-features build.
RUST_BUILD_TARGET = $(if $(filter release-cdylib,$(RUST_PROFILE)),build-cdylib,$(if $(filter release,$(RUST_PROFILE)),build-all-features,devel-build-all-features))
BUILD_DIR = build
# The job count of every `cmake --build`. Bounded: the unit tests each link the
# static debug library, about 0.9 GB of linker memory apiece, so an unbounded
# `--parallel` runs out of memory on an 8 GB machine.
BUILD_JOBS ?= 4
# The tag of the gRPC image; rust/tests/common/backend_pool.rs reads the same
# variable. Override it per worktree so concurrent sessions do not share images.
MULTILANG_IMAGE_TAG ?= dev
GRPC_IMAGE_TAG ?= confluent-kafka-rust/c-grpc-server:$(MULTILANG_IMAGE_TAG)
# Native (non-container) gRPC server builds for the multilanguage harness,
# written under the Rust target dir, where rust/tests/common/backend_pool.rs
# looks for them in MULTILANG_BACKEND_MODE=native.
GRPC_NATIVE_DIR = $(RUST_PROJECT_ROOT)/target/grpc-native
GRPC_PROTO_DIR = $(RUST_PROJECT_ROOT)/multilanguage-test-server/proto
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

# ---------------------------------------------------------------------------
# The examples (examples/README.md): the client and admin examples always, and
# the Schema Registry examples when CMake finds libschemaregistry, which
# `schemaregistry-deps` builds. REQUIRE_SCHEMAREGISTRY=ON makes a missing
# libschemaregistry an error instead of skipping those examples (CI sets it).
# ---------------------------------------------------------------------------
REQUIRE_SCHEMAREGISTRY ?= OFF
# libschemaregistry and its dependencies, built by `schemaregistry-deps`: vcpkg
# under VCPKG_ROOT (cloned and bootstrapped there when missing), the
# dependencies of examples/schemaregistry/vcpkg.json (its baseline pinned in
# vcpkg-configuration.json) and libschemaregistry at LIBSCHEMAREGISTRY_COMMIT,
# without Data Contract rules, whose KMS SDKs take hours to build. Outside the
# build directory, so `clean` keeps it; CI caches it.
SCHEMAREGISTRY_DEPS_DIR ?= $(HOME)/.cache/confluent-kafka-c/schemaregistry
VCPKG_ROOT ?= $(HOME)/vcpkg
# The vcpkg commit a missing VCPKG_ROOT is cloned at: it names the tool
# bootstrap downloads, the scripts the ports call, the toolchain file and the
# triplets, which the baseline does not pin. At or after the baseline; an
# existing VCPKG_ROOT is used as it is.
VCPKG_COMMIT = 9fa95bf687fa6ae7f2da0673a8067e5fc1515c27
LIBSCHEMAREGISTRY_REPO = https://github.com/confluentinc/libschemaregistry.git
LIBSCHEMAREGISTRY_COMMIT = 029895ca3054d3ecad5ff67e3854278d1ae64ad8
ifeq ($(shell uname -s),Darwin)
  VCPKG_TRIPLET ?= arm64-osx-release
else ifeq ($(ARCH),x86_64)
  VCPKG_TRIPLET ?= x64-linux-release
else
  VCPKG_TRIPLET ?= arm64-linux-release
endif
SCHEMAREGISTRY_PREFIX = $(SCHEMAREGISTRY_DEPS_DIR)/install
SCHEMAREGISTRY_VCPKG_INSTALLED = $(SCHEMAREGISTRY_DEPS_DIR)/vcpkg_installed
# The options of libschemaregistry's CMake build that change what it builds;
# the recipe adds the paths. VCPKG_MANIFEST_MODE=OFF: the toolchain uses the
# dependencies `vcpkg install` put in SCHEMAREGISTRY_VCPKG_INSTALLED, not
# libschemaregistry's own vcpkg.json, which lists the rules' KMS SDKs.
SCHEMAREGISTRY_CMAKE_OPTIONS = -DCMAKE_BUILD_TYPE=Release -DVCPKG_MANIFEST_MODE=OFF \
	-DSCHEMAREGISTRY_WITH_RULES=OFF -DSCHEMAREGISTRY_BUILD_TESTS=OFF -DSCHEMAREGISTRY_BUILD_EXAMPLES=OFF
# Names what was built: the libschemaregistry and vcpkg commits, the triplet and
# a checksum of the vcpkg manifest and configuration and of the CMake options,
# so a change to any of them rebuilds. Also the key CI caches the build under (`schemaregistry-key`),
# which is why it does not depend on file times, which a checkout resets.
SCHEMAREGISTRY_MANIFESTS = examples/schemaregistry/vcpkg.json examples/schemaregistry/vcpkg-configuration.json
SCHEMAREGISTRY_KEY := libschemaregistry-$(LIBSCHEMAREGISTRY_COMMIT)-vcpkg-$(VCPKG_COMMIT)-$(VCPKG_TRIPLET)-$(shell { cat $(SCHEMAREGISTRY_MANIFESTS); echo '$(SCHEMAREGISTRY_CMAKE_OPTIONS)'; } | cksum | cut -d' ' -f1)
SCHEMAREGISTRY_STAMP = $(SCHEMAREGISTRY_PREFIX)/.$(SCHEMAREGISTRY_KEY)
# The prefixes CMake searches for libschemaregistry and the dependencies its
# installed package leaves to its user.
SCHEMAREGISTRY_PREFIX_PATH = $(SCHEMAREGISTRY_PREFIX);$(SCHEMAREGISTRY_VCPKG_INSTALLED)/$(VCPKG_TRIPLET)

# Every target builds what it needs first: the Rust library of $(RUST_PROFILE)
# (rust-lib) and, for the host build, the Unity submodule the unit tests use.
.PHONY: rust-lib build devel-build test test-unit test-integration test-integration-ssl \
	test-integration-sasl-ssl test-integration-native verify verify-except-grpc-arm verify-macos \
	perf-build perf-broker-up perf-broker-down perf-smoke test-performance producer-perf-test consumer-perf-test \
	grpc-image grpc-native docs docs-check clean examples test-examples-integration-c \
	schemaregistry-deps schemaregistry-key

# The Rust library and its headers, built by rust/Makefile; a cargo no-op once
# they are current.
rust-lib:
	$(MAKE) -C $(RUST_PROJECT_ROOT) $(RUST_BUILD_TARGET)

build: rust-lib
	git -C $(REPO_ROOT) submodule update --init c/tests/unity
	cmake -S . -B $(BUILD_DIR) \
		-DRUST_PROJECT_ROOT=$(RUST_PROJECT_ROOT) \
		-DRUST_PROFILE=$(RUST_PROFILE) \
		-DCMAKE_C_FLAGS="$(CFLAGS_EXTRA)" \
		-DREQUIRE_SCHEMAREGISTRY=$(REQUIRE_SCHEMAREGISTRY) \
		-DCMAKE_PREFIX_PATH="$(SCHEMAREGISTRY_PREFIX_PATH)"
	cmake --build $(BUILD_DIR) --parallel $(BUILD_JOBS)

devel-build: build

# CTest unit suite, then the C-backend arm of the Rust multilanguage
# integration suite.
test: test-unit test-integration

# The C gate: the unit tests, the gRPC multilanguage arm, the admin examples
# against a broker, then the smoke runs of the performance tests against a
# compose broker. Recipe lines rather than prerequisites so each stage runs
# after the one before. CI runs the admin examples in "verify-c (Linux amd64) —
# admin examples".
verify: test
	$(MAKE) test-examples-integration-c
	$(MAKE) test-performance

# `verify` without the gRPC multilanguage arm and the admin examples: the unit
# tests, then the performance smoke runs, as python/ and dotnet/ chain theirs.
# The CI job "verify-c (Linux amd64) — plaintext". CI runs the arm in "verify-c
# (Linux amd64) — plaintext gRPC arm" (`test-integration`), as it runs the ssl
# / sasl_ssl arms in jobs of their own, and the admin examples in "verify-c
# (Linux amd64) — admin examples".
verify-except-grpc-arm: test-unit
	$(MAKE) test-performance

# The macOS gate: the unit tests, then the gRPC multilanguage arm with the gRPC
# server as a native host process, since the Linux container arm cannot run on
# macOS, then the admin examples against a broker, as dotnet/Makefile's
# `verify-macos` runs .NET's. The Schema Registry examples are built only when
# libschemaregistry is found (REQUIRE_SCHEMAREGISTRY stays OFF).
verify-macos: test-unit
	$(MAKE) test-integration-native
	$(MAKE) test-examples-integration-c

test-unit: build
	$(call selected_run,--section c.unit --ctest -C $(CURDIR)/$(BUILD_DIR) -- ctest --output-on-failure {})

# The C-backend arm of the multilanguage suite: build the gRPC server image,
# then run the `__grpc_c` tests of the Rust harness against it.
#
# Cross-arch guard: Dockerfile.grpc COPYs the *host-built*
# rust/target/$(RUST_PROFILE)/libconfluent_kafka.a (+ confluent_kafka.h) straight into
# a Linux container and links it with the container's GNU ld. On a non-Linux
# host that artifact is the wrong object format (Mach-O on macOS), so the image
# cannot build/link. Cross-compiling host->Linux is out of scope for a dev-box
# run, so off Linux this SELF-SKIPS with a loud notice and exits 0. It is NOT
# skipped in CI, which runs on Linux. The skip is honest -- it never claims the
# container arm passed, only that this host cannot build the Linux image.
#
# The image build is invoked *inside* the recipe (rather than as a
# prerequisite) so the skip also short-circuits the Docker build.
test-integration: rust-lib
	@if [ "$$(uname -s)" != "Linux" ]; then \
		printf '\n========================================================================\n'; \
		printf 'SKIP C test-integration: host is %s, not Linux.\n' "$$(uname -s)"; \
		printf '\n'; \
		printf 'The C gRPC-server image COPYs the host-built\n'; \
		printf '  rust/target/$(RUST_PROFILE)/libconfluent_kafka.a\n'; \
		printf 'into a Linux container and links it with GNU ld. On this host that\n'; \
		printf 'artifact is Mach-O, so the image cannot build/link.\n'; \
		printf 'This container arm runs only in CI'"'"'s Linux verify-c gRPC arm jobs.\n'; \
		printf 'Run it natively on this host with: %smake -C c test-integration-native\n' \
			"$${INTEGRATION_TEST_PROTOCOL:+INTEGRATION_TEST_PROTOCOL=$$INTEGRATION_TEST_PROTOCOL }"; \
		printf '========================================================================\n\n'; \
	else \
		$(call selected_run,--section c.integration -- $(MAKE) -C $(CURDIR) grpc-image) && \
		$(MAKE) -C $(RUST_PROJECT_ROOT) test-integration-grpc-c; \
	fi

# The same arm over the SSL / SASL_SSL CONTAINER listeners (CTLSONLY :9100 /
# CSASLTLS :9101), which INTEGRATION_TEST_PROTOCOL selects
# (rust/tests/common/test_context.rs); the harness passes the matching TLS and
# SASL settings to the gRPC server. They inherit the non-Linux skip.
test-integration-ssl:
	INTEGRATION_TEST_PROTOCOL=ssl $(MAKE) test-integration
test-integration-sasl-ssl:
	INTEGRATION_TEST_PROTOCOL=sasl_ssl $(MAKE) test-integration

# The C arm with the gRPC server as a host process instead of a container
# (MULTILANG_BACKEND_MODE=native, rust/tests/common/backend_pool.rs): only the
# broker runs in Docker. Used on macOS; also works on Linux.
test-integration-native: grpc-native
	$(MAKE) -C $(RUST_PROJECT_ROOT) test-integration-grpc-c-native

# ---------------------------------------------------------------------------
# The performance tests, tests/producer_perf_test.c and
# tests/consumer_perf_test.c: the C forms of the Rust producer test
# (rust/tests/performance/producer_perf_test.rs, the same environment) and of
# rust/consumer-perf (the same flags). CLIENT_VERSION selects the backend: 3,
# the Rust client's C bindings (default), or 2, librdkafka, compiled in when
# CMake finds it. They link the library as it ships (release-cdylib), as a
# benchmark should, from a build directory of their own, so the unit tests'
# build keeps its debug library.
#
# Given no broker, a test runs as the latency smoke run against the
# single-node broker of tests/performance/docker-compose.yml, which the targets
# below start before it and always remove after it (`down -v`), a failed run
# included; PERF_KAFKA_PORT is its host port. A broker that perf-broker-up
# started for this checkout and port is used instead, and left up.
# ---------------------------------------------------------------------------
PERF_BUILD_DIR = build-perf
PERF_KAFKA_PORT ?= 19092
export PERF_KAFKA_PORT
# The project of perf-broker-up's broker: per user, port and checkout (a hash
# of its path), so two checkouts or two ports never share or recreate one.
PERF_COMPOSE_PROJECT ?= c-perf-$(shell id -u)-$(PERF_KAFKA_PORT)-$(shell printf '%s' '$(CURDIR)' | cksum | cut -d' ' -f1)
PERF_COMPOSE_FILE = $(CURDIR)/tests/performance/docker-compose.yml
PERF_COMPOSE = docker compose -p $(PERF_COMPOSE_PROJECT) -f $(PERF_COMPOSE_FILE)
# `$(call with_perf_broker,<command>)`: the command with a compose broker up.
# While perf-broker-up's broker runs, the command uses it and leaves it up.
# Otherwise the broker is the run's own, its project suffixed with the shell's
# pid, so a second run on the same port fails at once ("port is already
# allocated") instead of sharing it; it is removed with its volumes when the
# shell exits, whatever the command's status. The signals that end a run (INT,
# TERM, HUP from a closed terminal, QUIT) are trapped, since dash runs the EXIT
# trap only on `exit` or a trapped signal; a SIGKILL leaves the broker up, and
# perf-broker-down removes it.
with_perf_broker = if [ -n "$$($(PERF_COMPOSE) ps -q --status running 2>/dev/null)" ]; then \
		echo ">>> Using the running broker of perf-broker-up ($(PERF_COMPOSE_PROJECT))"; $(1); \
	else \
		run_compose="docker compose -p $(PERF_COMPOSE_PROJECT)-$$$$ -f $(PERF_COMPOSE_FILE)"; \
		trap '$$run_compose down -v' EXIT; \
		trap 'exit 129' HUP; trap 'exit 130' INT; trap 'exit 131' QUIT; trap 'exit 143' TERM; \
		$$run_compose up -d --wait && $(1); \
	fi

perf-build:
	$(MAKE) rust-lib RUST_PROFILE=release-cdylib
	git -C $(REPO_ROOT) submodule update --init c/tests/unity
	cmake -S . -B $(PERF_BUILD_DIR) \
		-DRUST_PROJECT_ROOT=$(RUST_PROJECT_ROOT) \
		-DRUST_PROFILE=release-cdylib \
		-DCMAKE_C_FLAGS="$(CFLAGS_EXTRA)"
	cmake --build $(PERF_BUILD_DIR) --parallel $(BUILD_JOBS) --target producer_perf_test consumer_perf_test

# The compose broker on 127.0.0.1:$(PERF_KAFKA_PORT), up once it serves, kept
# between runs: the targets above use it, and leave it up, while it runs.
# perf-broker-down removes it with its volumes, and also the brokers that runs
# of this checkout on this port left behind (a run killed with SIGKILL): the
# projects $(PERF_COMPOSE_PROJECT)-<pid>. Another checkout's or port's projects
# have another name and are left alone; a run of this checkout on this port
# that is still going loses its broker.
perf-broker-up:
	$(PERF_COMPOSE) up -d --wait

perf-broker-down:
	$(PERF_COMPOSE) down -v
	@for project in $$(docker compose ls -a -q | grep -E '^$(PERF_COMPOSE_PROJECT)-[0-9]+$$'); do \
		echo ">>> Removing the broker a run left behind ($$project)"; \
		docker compose -p $$project -f $(PERF_COMPOSE_FILE) down -v || exit 1; \
	done

# The smoke runs of $(PERF_SMOKE_TESTS) (producer_perf_test,
# consumer_perf_test) against the compose broker: the producer at 100 records/s
# for 10 s and the consumer at 100 records/s for 10 s, each with a 70 ms p99
# budget, in $(PERF_BUILD_DIR). A broker given in the environment is not used.
# (The case patterns open with `(`, so make's `$(call)` sees balanced parentheses.)
PERF_SMOKE_TESTS ?= producer_perf_test consumer_perf_test
perf-smoke:
	@$(call with_perf_broker,cd $(PERF_BUILD_DIR) && \
	for test in $(PERF_SMOKE_TESTS); do \
		echo ">>> $$test: smoke run against the compose broker"; \
		case $$test in \
		(producer_perf_test) env -u BOOTSTRAP_SERVERS ./producer_perf_test ;; \
		(consumer_perf_test) ./consumer_perf_test --results-file consumer_results.json ;; \
		(*) echo "unknown performance test $$test" >&2; false ;; \
		esac || exit 1; \
	done)

# The smoke runs, as the c.performance section of the test selection selects
# them (both when it selects the whole section, or when there is none). The
# build runs inside the selected command, so a selection without the section
# builds nothing.
test-performance:
	$(call selected_run,--section c.performance --default producer_perf_test --default consumer_perf_test -- \
		sh -c '$(MAKE) -C "$(CURDIR)" perf-build && $(MAKE) -C "$(CURDIR)" perf-smoke PERF_SMOKE_TESTS="$$*"' \
		perf-smoke {})

# The producer benchmark, with the Rust producer test's environment variables:
# against BOOTSTRAP_SERVERS when it is set, else the smoke run with the compose
# broker up around it. Run in this directory, where it writes metrics.jsonl and
# results.json.
producer-perf-test: perf-build
	@if [ -n "$$BOOTSTRAP_SERVERS" ]; then \
		./$(PERF_BUILD_DIR)/producer_perf_test; \
	else \
		$(call with_perf_broker,./$(PERF_BUILD_DIR)/producer_perf_test); \
	fi

# The consumer benchmark, with rust/consumer-perf's flags in ARGS: against the
# broker ARGS gives with --bootstrap / -b, else the smoke run with the compose
# broker up around it. Run in this directory, where it writes under
# consumer-perf/results unless ARGS gives --results-dir.
ARGS ?=
consumer-perf-test: perf-build
ifneq ($(filter --bootstrap -b,$(ARGS)),)
	./$(PERF_BUILD_DIR)/consumer_perf_test $(ARGS)
else
	@$(call with_perf_broker,./$(PERF_BUILD_DIR)/consumer_perf_test $(ARGS))
endif

# C++ gRPC server image for the multilang test harness. Context is the repo
# root; it copies libconfluent_kafka.a from rust/target/$(RUST_PROFILE)/.
# Needs only the Rust artifacts: the Dockerfile runs cmake on
# grpc_server/ inside the container, so the host-side `build` contributes
# nothing the image consumes.
grpc-image: rust-lib
	docker build \
		-t $(GRPC_IMAGE_TAG) \
		--build-arg RUST_PROFILE=$(RUST_PROFILE) \
		-f $(REPO_ROOT)/c/Dockerfile.grpc \
		$(REPO_ROOT)

# The C++ gRPC server for the native (host-process) C arm, linked against the
# host's libconfluent_kafka.a. Requires the gRPC C++ and protobuf development
# packages (headers, protoc, grpc_cpp_plugin, pkg-config) on the host.
grpc-native: rust-lib
	cmake -S grpc_server -B $(GRPC_NATIVE_DIR)/c-build -DCMAKE_BUILD_TYPE=Release \
		-DRUST_LIB_DIR=$(RUST_PROJECT_ROOT)/target/$(RUST_PROFILE) \
		-DRUST_INCLUDE_DIR=$(RUST_PROJECT_ROOT)/target/include \
		-DPROTO_DIR=$(GRPC_PROTO_DIR)
	cmake --build $(GRPC_NATIVE_DIR)/c-build --parallel $(BUILD_JOBS)
	mkdir -p $(GRPC_NATIVE_DIR)/c
	cp $(GRPC_NATIVE_DIR)/c-build/kafka_grpc_server $(GRPC_NATIVE_DIR)/c/kafka_grpc_server

# The Doxygen HTML of both headers, in $(BUILD_DIR)/docs/{c,bindings}/html.
# docs-check fails on any Doxygen warning (CI: c-doc-check). Neither is part of
# `verify`, as Doxygen is not a build dependency.
DOCS_DIR = $(BUILD_DIR)/docs
DOXYGEN ?= doxygen
# $(call doxygen_run,<header>,<output dir>,<NO|FAIL_ON_WARNINGS>)
doxygen_run = DOXYGEN_HEADER=$(RUST_PROJECT_ROOT)/target/include/$(1) DOXYGEN_OUT=$(2) \
	DOXYGEN_WARN_AS_ERROR=$(3) $(DOXYGEN) Doxyfile

docs docs-check: rust-lib
	@command -v $(DOXYGEN) >/dev/null || { echo "$(DOXYGEN) not found: install Doxygen (apt install doxygen, brew install doxygen) to build the C API docs" >&2; exit 1; }
	mkdir -p $(DOCS_DIR)/c $(DOCS_DIR)/bindings
	@# Both headers run before the target fails, so one run reports every warning.
	status=0; \
	$(call doxygen_run,confluent_kafka.h,$(DOCS_DIR)/c,$(if $(filter docs-check,$@),FAIL_ON_WARNINGS,NO)) || status=1; \
	$(call doxygen_run,confluent_kafka_bindings.h,$(DOCS_DIR)/bindings,$(if $(filter docs-check,$@),FAIL_ON_WARNINGS,NO)) || status=1; \
	exit $$status

schemaregistry-deps: $(SCHEMAREGISTRY_STAMP)

# Prints the key of the libschemaregistry build, for CI's cache.
schemaregistry-key:
	@echo $(SCHEMAREGISTRY_KEY)

$(SCHEMAREGISTRY_STAMP):
	@if [ ! -x $(VCPKG_ROOT)/vcpkg ]; then \
		if [ ! -d $(VCPKG_ROOT)/.git ]; then \
			git clone https://github.com/microsoft/vcpkg.git $(VCPKG_ROOT) && \
			git -C $(VCPKG_ROOT) checkout -q $(VCPKG_COMMIT) || exit 1; \
		fi; \
		$(VCPKG_ROOT)/bootstrap-vcpkg.sh -disableMetrics; \
	fi
	mkdir -p $(SCHEMAREGISTRY_DEPS_DIR)/vcpkg-binary-cache
	$(VCPKG_ROOT)/vcpkg install --disable-metrics \
		--x-manifest-root=$(CURDIR)/examples/schemaregistry \
		--x-install-root=$(SCHEMAREGISTRY_VCPKG_INSTALLED) \
		--triplet=$(VCPKG_TRIPLET) --host-triplet=$(VCPKG_TRIPLET) \
		--binarysource='clear;files,$(SCHEMAREGISTRY_DEPS_DIR)/vcpkg-binary-cache,readwrite'
	rm -rf $(SCHEMAREGISTRY_DEPS_DIR)/src $(SCHEMAREGISTRY_DEPS_DIR)/build $(SCHEMAREGISTRY_PREFIX)
	git init -q $(SCHEMAREGISTRY_DEPS_DIR)/src
	git -C $(SCHEMAREGISTRY_DEPS_DIR)/src fetch -q --depth 1 $(LIBSCHEMAREGISTRY_REPO) $(LIBSCHEMAREGISTRY_COMMIT)
	git -C $(SCHEMAREGISTRY_DEPS_DIR)/src checkout -q FETCH_HEAD
	cmake -S $(SCHEMAREGISTRY_DEPS_DIR)/src -B $(SCHEMAREGISTRY_DEPS_DIR)/build \
		$(SCHEMAREGISTRY_CMAKE_OPTIONS) \
		-DCMAKE_TOOLCHAIN_FILE=$(VCPKG_ROOT)/scripts/buildsystems/vcpkg.cmake \
		-DVCPKG_INSTALLED_DIR=$(SCHEMAREGISTRY_VCPKG_INSTALLED) \
		-DVCPKG_TARGET_TRIPLET=$(VCPKG_TRIPLET) \
		-DCMAKE_INSTALL_PREFIX=$(SCHEMAREGISTRY_PREFIX)
	cmake --build $(SCHEMAREGISTRY_DEPS_DIR)/build --parallel $(BUILD_JOBS)
	cmake --install $(SCHEMAREGISTRY_DEPS_DIR)/build
	touch $@

# The examples, built with the rest of the C project into $(BUILD_DIR)/examples.
examples: build

# The admin examples against brokers in Docker: the Rust harness's admin
# examples test (rust/tests/integration/admin_examples_test.rs) with
# ADMIN_EXAMPLES_LANGUAGE=c starts each admin_<name> with the command line of
# each scenario and checks its exit code and output, as it does for the Rust
# examples.
test-examples-integration-c: examples
	ADMIN_EXAMPLES_C=$(CURDIR)/$(BUILD_DIR)/examples \
		$(MAKE) -C $(RUST_PROJECT_ROOT) test-integration-admin-examples-c

clean:
	rm -rf $(BUILD_DIR) $(PERF_BUILD_DIR)
