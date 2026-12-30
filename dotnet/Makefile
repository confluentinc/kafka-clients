# .NET binding targets: `make -C dotnet <target>` from the repository root, or
# `make <target>` from this directory. A target that needs the Rust library
# builds it first (rust-lib, or the release build of pack and the benchmarks,
# rust/Makefile `build-cdylib`).
# REPO_ROOT / RUST_PROJECT_ROOT follow python/Makefile and c/Makefile:
# RUST_PROJECT_ROOT is the Rust workspace (rust/), NOT the repository root.
#
# Every cargo command runs from $(RUST_PROJECT_ROOT), through rust/Makefile
# (`$(MAKE) -C $(RUST_PROJECT_ROOT) <target>`): rust-toolchain.toml and
# .cargo/config.toml (the `xtask` alias) are looked up from the current
# directory, so `cargo --manifest-path rust/Cargo.toml` from here would lose both.
REPO_ROOT ?= $(realpath ..)
RUST_PROJECT_ROOT ?= $(REPO_ROOT)/rust
# The gRPC server builds of the multilanguage harness, written under the Rust
# target dir, where rust/tests/common/backend_pool.rs looks for them.
GRPC_NATIVE_DIR = $(RUST_PROJECT_ROOT)/target/grpc-native

# .NET tooling knobs. `dotnet` is resolved from PATH (the CI job provisions it
# via .semaphore/install-dotnet.sh; local dev uses its own install). Operations
# target the SOLUTION explicitly — Confluent.Kafka.sln holds only the library
# (Confluent.Kafka), its unit tests (Confluent.Kafka.UnitTests) and its
# broker-backed integration tests (Confluent.Kafka.IntegrationTests). The
# grpc-server project is deliberately NOT in the solution (it needs protoc and is
# built only by `grpc-native` below), so building/formatting/testing the .sln
# never drags it in.
DOTNET ?= dotnet
DOTNET_CONFIG ?= Release
# The cargo profile directory of the Rust library the tests link,
# $(RUST_PROJECT_ROOT)/target/$(RUST_PROFILE): the debug all-features build, the
# library unit the Rust tests build (rust/Makefile `devel-build-all-features`).
# CARGO_PROFILE_PROP points Confluent.Kafka.csproj's native copy at it, whatever
# $(DOTNET_CONFIG) is; every build and test of the test paths passes it. pack-dotnet
# and the perf benchmarks build and link the library as the package ships it
# instead: release-cdylib (rust/Makefile `build-cdylib`: the platform's
# certificate verifier, no Mozilla bundle), which Confluent.Kafka.csproj reads in
# its Release configuration.
RUST_PROFILE ?= debug
RUST_BUILD_TARGET = $(if $(filter release-cdylib,$(RUST_PROFILE)),build-cdylib,$(if $(filter release,$(RUST_PROFILE)),build,devel-build-all-features))
CARGO_PROFILE_PROP = -p:CargoProfileDir=$(RUST_PROFILE)
SOLUTION := $(REPO_ROOT)/dotnet/Confluent.Kafka.sln

# `$(call selected_run,<options> -- <command>)` runs the command only when the
# test selection (the file TEST_SELECTION names, see the root's
# `select-tests`) selects its section (`dotnet.solution`, `dotnet.soak`,
# `dotnet.performance`, `dotnet.grpc`), and always when none applies. With
# `--dotnet`, an argument `{}` stands for the `--filter` selecting the tests the
# section names, and-ed with the `--dotnet-filter` expression, or for that
# expression alone when the whole suite runs. See `cargo xtask help`
# (`selected-run`). The subshell keeps the `cd`, which cargo needs to find the
# toolchain and the `xtask` alias, from leaking into the rest of the recipe;
# for the same reason an environment variable for the command goes after `--`
# through `env`.
selected_run = (cd $(RUST_PROJECT_ROOT) && cargo -q xtask selected-run -C $(CURDIR) $(1))

.PHONY: grpc-native grpc-native-aot rust-lib \
	test-integration test-integration-ssl test-integration-sasl-ssl test-integration-aot \
	build-dotnet test-dotnet check-dotnet test-soak-dotnet test-grpc-server-dotnet \
	test-examples-dotnet test-examples-integration-dotnet test-verifiable-clients-dotnet test-dotnet-macos verify verify-except-grpc-arm verify-macos \
	pack-dotnet package-check-dotnet coverage-dotnet test-aot-dotnet

# Build the .NET gRPC server of the multilanguage arms (M17/P1): grpc-server, whose one target framework is net10.0, into
# rust/target/grpc-native/dotnet, where rust/tests/common/backend_pool.rs runs it with
# `dotnet` on the ASP.NET Core 10 runtime SDK 10 brings. CONSUMER_FLAVOR=async in its
# environment makes it host the async services. rust-lib builds the debug all-features Rust library first.
#
# Confluent.Kafka.csproj's native-copy <Content> item copies
# rust/target/$(CargoProfileDir)/libconfluent_kafka.* into the output, and
# CargoProfileDir follows the configuration unless it is given: $(CARGO_PROFILE_PROP)
# points it at the debug library rust-lib builds, with the .NET configuration
# pinned to Release.
grpc-native: rust-lib
	$(DOTNET) build -c Release $(CARGO_PROFILE_PROP) -f net10.0 $(REPO_ROOT)/dotnet/grpc-server/Confluent.Kafka.GrpcServer.csproj -o $(GRPC_NATIVE_DIR)/dotnet

# The Native AOT build of the same server (GrpcServerAot,
# Confluent.Kafka.GrpcServer.csproj) into rust/target/grpc-native/dotnet-aot, for
# test-integration-aot: one executable with the native library beside it,
# which needs no .NET runtime. A Native AOT publish needs the platform's C
# toolchain, and fails on a trim or AOT warning (TreatWarningsAsErrors). `-c
# Release` and $(CARGO_PROFILE_PROP) are pinned for the reason given above.
grpc-native-aot: rust-lib
	$(DOTNET) publish -c Release $(CARGO_PROFILE_PROP) -f net10.0 --use-current-runtime -p:GrpcServerAot=true $(REPO_ROOT)/dotnet/grpc-server/Confluent.Kafka.GrpcServer.csproj -o $(GRPC_NATIVE_DIR)/dotnet-aot

# The .NET-backend arms of the multilanguage suite: build the gRPC server and the
# Kafka test server, then run the `__grpc_dotnet` tests of the Rust harness
# (rust/Makefile's test-integration-grpc-dotnet; the filter also matches
# `__grpc_dotnet_async`), which runs both as child processes. Needs the .NET 10
# SDK on PATH. Grpc.Tools has no macOS arm64 protoc; its macosx_x64 one runs
# under Rosetta 2.
test-integration:
	$(call selected_run,--section dotnet.grpc -- $(MAKE) -C $(CURDIR) grpc-native)
	$(call selected_run,--section dotnet.grpc -- $(MAKE) -C $(RUST_PROJECT_ROOT) test-server)
	$(MAKE) -C $(RUST_PROJECT_ROOT) test-integration-grpc-dotnet

# The same arms over the SSL / SASL_SSL listeners, which INTEGRATION_TEST_PROTOCOL
# selects (rust/tests/common/test_context.rs); the harness passes the matching
# TLS and SASL settings to the gRPC servers.
test-integration-ssl:
	INTEGRATION_TEST_PROTOCOL=ssl $(MAKE) test-integration
test-integration-sasl-ssl:
	INTEGRATION_TEST_PROTOCOL=sasl_ssl $(MAKE) test-integration

# The same arms against the Native AOT build of the server and binding
# (grpc-native-aot), which the harness runs without the dotnet host. Besides the
# .NET 10 SDK it needs the platform's C toolchain.
test-integration-aot:
	$(call selected_run,--section dotnet.grpc -- $(MAKE) -C $(CURDIR) grpc-native-aot)
	$(call selected_run,--section dotnet.grpc -- $(MAKE) -C $(RUST_PROJECT_ROOT) test-server)
	$(MAKE) -C $(RUST_PROJECT_ROOT) test-integration-grpc-dotnet-aot

# The Rust library the .NET binding loads, built by rust/Makefile: the debug
# all-features build, the shipped one for RUST_PROFILE=release-cdylib, or the
# release one for RUST_PROFILE=release; a cargo
# no-op once it is current.
rust-lib:
	$(MAKE) -C $(RUST_PROJECT_ROOT) $(RUST_BUILD_TARGET)

# Two-stage build (CLAUDE.md §7.1, firm order): the Rust core produces the
# native cdylib + generated header FIRST, then `dotnet build` compiles the
# binding and copies that native into $(OutDir). Never build .NET before Rust —
# the native would not exist and the csproj's EnsureNativeLibraryExists target
# fails fast.
#
# rust/Makefile's `devel-build-all-features` is the debug all-features library,
# the one the Rust tests and the other bindings' tests build, so it compiles
# nothing after them; $(CARGO_PROFILE_PROP) makes the .NET build copy it, with
# the .NET configuration left at $(DOTNET_CONFIG). It runs in
# $(RUST_PROJECT_ROOT) (see the header), so it works from any directory.
#
# The `dotnet build` compiles the full TFM matrix: the library
# (net462;netstandard2.0;net10.0), the unit-test project (net462;net10.0), the
# netstandard2.0 unit-test project (net10.0, against the library's netstandard2.0 build)
# and the integration-test project (net10.0).
# The net462 legs are BUILD-VERIFIED here (cross-platform via
# Microsoft.NETFramework.ReferenceAssemblies, Decision 2a) but never RUN — net462
# cannot execute on Linux; test execution is net10.0 only (see test-dotnet).
build-dotnet: rust-lib
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(SOLUTION)

# build + the solution's tests: the unit tests (Mock* tests, no broker) and the
# integration tests (a cluster of the Kafka test server, as
# python/test/integration uses), then the soak client's tests. Mirrors the
# python/c per-binding `test` target. The checks that are not tests are
# `check-dotnet` below; Directory.Build.props already makes analyzer and style
# violations build errors (TreatWarningsAsErrors, EnforceCodeStyleInBuild).
#
# Tests RUN on net10.0, on the runtime SDK 10 brings (Decision 2 also ran net8.0,
# which went with the library's net8.0 build: .NET 8 is out of Microsoft support). The solution's
# Confluent.Kafka.UnitTests.NetStandard runs the unit tests against the library's
# netstandard2.0 build, the one a .NET 8 application loads. net462 is build-verified
# by build-dotnet, not run here.
#
# DOTNET_TEST_FILTER, empty by default, is a `dotnet test --filter` expression for
# the test line. test-dotnet-macos below sets it to leave the
# integration tests out, as the macOS bindings job runs only Python's unit tests. The
# test selection's `dotnet.solution` narrows it further. The build always runs.
DOTNET_TEST_FILTER ?=

# The Kafka test server is for the integration tests, so it is built only when no
# filter leaves them out.
test-dotnet: build-dotnet
	$(if $(DOTNET_TEST_FILTER),,$(call selected_run,--section dotnet.solution -- $(MAKE) -C $(RUST_PROJECT_ROOT) test-server))
	$(call selected_run,--section dotnet.solution --dotnet --dotnet-filter '$(DOTNET_TEST_FILTER)' -- $(DOTNET) test -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 $(SOLUTION) {})
	$(MAKE) test-soak-dotnet

# test-dotnet without the integration tests (the unit and soak tests still run),
# for macOS, where Python's job also runs only its unit tests: this binding's
# own broker-backed tests run on Linux and Windows.
test-dotnet-macos:
	$(MAKE) DOTNET_TEST_FILTER='FullyQualifiedName!~Confluent.Kafka.IntegrationTests' test-dotnet

# The .NET gate (dotnet/CLAUDE.md §7.5): the tests, the gRPC arms, the admin
# examples against a broker, then the net10.0 p99 perf stage.
# Recipe lines rather than prerequisites so each stage runs after the one before.
# The checks that are not tests are check-dotnet, which CI runs in "check-dotnet
# (Linux amd64)". CI runs the admin examples in "verify-dotnet (Linux amd64) —
# admin examples".
verify: test-dotnet
	$(MAKE) test-integration
	$(MAKE) test-examples-integration-dotnet
	$(MAKE) test-integration-perf-dotnet

# `verify` without the gRPC arms and the admin examples: the CI job
# "verify-dotnet (Linux amd64) — plaintext". CI runs the arms in "verify-dotnet
# (Linux amd64) — plaintext gRPC arm" (`test-integration`), as it does for C and
# Python and as it runs the ssl / sasl_ssl arms, and the admin examples in
# "verify-dotnet (Linux amd64) — admin examples".
verify-except-grpc-arm: test-dotnet
	$(MAKE) test-integration-perf-dotnet

# The macOS gate: the unit and soak tests, then the gRPC multilanguage arm, then
# the admin examples against a broker. No perf stage.
verify-macos: test-dotnet-macos
	$(MAKE) test-integration
	$(MAKE) test-examples-integration-dotnet

# The checks that are not tests: `dotnet format --verify-no-changes`, which
# enforces the checked-in .editorconfig, over the solution and over the soak
# projects and tools/AotSmoke, which are outside it (the soak projects built
# first, as the soak tests build them), then the examples' build and format
# check. CI runs them in their own job, "check-dotnet (Linux amd64)".
check-dotnet: build-dotnet
	$(DOTNET) format $(SOLUTION) --verify-no-changes
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(SOAK_TESTS)
	$(DOTNET) format $(SOAK_CLIENT) --verify-no-changes
	$(DOTNET) format $(SOAK_TESTS) --verify-no-changes
	$(DOTNET) format $(AOT_SMOKE) --verify-no-changes
	$(MAKE) test-examples-dotnet

# ---------------------------------------------------------------------------
# Soak client (M16/P1). Kept OUT of the solution (like grpc-server and the perf
# suite): it carries the OpenTelemetry dependency tree, which must not be
# restored on the functional gate's critical path. Invoked by path — and by
# `test-dotnet` above, mirroring PR #172's `test: … $(MAKE) test-soak` wiring on
# the Python side.
#
# ⚠ The soak projects' format pass, in `check-dotnet`, is the direct consequence
# of the projects being outside the solution: `dotnet format $(SOLUTION)` does not
# reach them, so without it the soak would ship unformatted while the gate read
# green.
#
# Depends on build-dotnet for the two-stage build (CLAUDE.md §7.1): the soak
# P/Invokes the same native, and Confluent.Kafka.csproj's EnsureNativeLibraryExists
# fails loudly if cargo has not run. Both steps are incremental, so the re-entry
# from test-dotnet costs almost nothing.
#
# Tests RUN on net10.0 (the soak exe targets exactly that; net462 is deliberately
# absent — the client is run by `dotnet <dll>` on a Linux box, never on .NET
# Framework).
# ---------------------------------------------------------------------------
SOAK_DIR := $(REPO_ROOT)/dotnet/soak
SOAK_CLIENT := $(SOAK_DIR)/SoakClient/SoakClient.csproj
SOAK_TESTS := $(SOAK_DIR)/SoakClient.Tests/SoakClient.Tests.csproj

test-soak-dotnet: build-dotnet
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(SOAK_TESTS)
	$(call selected_run,--section dotnet.soak --dotnet -- $(DOTNET) test -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 $(SOAK_TESTS) {})

# ---------------------------------------------------------------------------
# The examples (dotnet/examples/README.md). Kept out of the solution, like the soak
# client: they target net10.0 only, as a user's program would. Their own solution
# holds them; test-examples-dotnet builds it and checks its format, so the examples
# cannot rot.
# test-examples-integration-dotnet runs the admin examples against the Kafka test server:
# the Rust harness's admin examples test (rust/tests/integration/admin_examples_test.rs)
# with ADMIN_EXAMPLES_LANGUAGE=dotnet starts AdminApis with the command line of each
# scenario and checks its exit code and output, as it does for the Rust examples.
# ---------------------------------------------------------------------------
EXAMPLES_SOLUTION := $(REPO_ROOT)/dotnet/examples/Confluent.Kafka.Examples.sln

test-examples-dotnet: build-dotnet
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(EXAMPLES_SOLUTION)
	$(DOTNET) format $(EXAMPLES_SOLUTION) --verify-no-changes

test-examples-integration-dotnet: rust-lib
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(EXAMPLES_SOLUTION)
	$(MAKE) -C $(RUST_PROJECT_ROOT) test-server
	ADMIN_EXAMPLES_DOTNET=$(REPO_ROOT)/dotnet/examples/AdminApis/bin/$(DOTNET_CONFIG)/net10.0/AdminApis.dll \
		$(MAKE) -C $(RUST_PROJECT_ROOT) test-integration-admin-examples-dotnet

# ---------------------------------------------------------------------------
# Unit-test coverage of the Confluent.Kafka library.
#
# Runs Confluent.Kafka.UnitTests on net10.0 with Microsoft Code Coverage, the
# collector that Microsoft.NET.Test.Sdk already brings, and turns its Cobertura
# output into a report with ReportGenerator, a local tool pinned in
# .config/dotnet-tools.json. Only the Confluent.Kafka assembly is counted, not
# the test assembly. One TFM is enough: net462 cannot run outside Windows, and the
# netstandard2.0 build is the same code but for a few #if branches. -sourcedirs lets
# the HTML report find the sources
# in a CI build, whose PDBs name them /_/... (Directory.Build.props).
#
# Writes artifacts/coverage/report (Summary.txt, printed at the end, and an HTML
# report), then prints a second total without Confluent.Kafka.Common.Errors: the
# generated exception classes, whose unused constructor overloads are most of the
# uncovered lines. CI runs it in the "coverage-dotnet (Linux amd64)" job and keeps
# the HTML report as the workflow artifact coverage/dotnet.tar.gz. It reports only;
# there is no threshold.
# ---------------------------------------------------------------------------
COVERAGE_DIR := $(REPO_ROOT)/dotnet/artifacts/coverage
UNIT_TESTS := $(REPO_ROOT)/dotnet/tests/Confluent.Kafka.UnitTests/Confluent.Kafka.UnitTests.csproj
REPORTGENERATOR = $(DOTNET) tool run reportgenerator

coverage-dotnet: build-dotnet
	rm -rf $(COVERAGE_DIR)
	$(DOTNET) tool restore
	$(DOTNET) test -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 $(UNIT_TESTS) \
		--collect 'Code Coverage;Format=cobertura' --results-directory $(COVERAGE_DIR)/raw
	$(REPORTGENERATOR) '-reports:$(COVERAGE_DIR)/raw/**/*.cobertura.xml' '-targetdir:$(COVERAGE_DIR)/report' \
		'-sourcedirs:$(REPO_ROOT)' '-assemblyfilters:+Confluent.Kafka' \
		'-reporttypes:TextSummary;Html' -verbosity:Warning
	$(REPORTGENERATOR) '-reports:$(COVERAGE_DIR)/raw/**/*.cobertura.xml' '-targetdir:$(COVERAGE_DIR)/report-without-errors' \
		'-sourcedirs:$(REPO_ROOT)' '-assemblyfilters:+Confluent.Kafka' '-classfilters:-Confluent.Kafka.Common.Errors.*' \
		'-reporttypes:TextSummary' -verbosity:Warning
	cat $(COVERAGE_DIR)/report/Summary.txt
	@echo 'Without Confluent.Kafka.Common.Errors (the generated exception classes):'
	@sed -n '2,/^$$/p' $(COVERAGE_DIR)/report-without-errors/Summary.txt

# ---------------------------------------------------------------------------
# The verifiable clients (dotnet/tools/VerifiableClients), the producer and consumer
# tools Kafka's system tests drive. Their tests alone, on net10.0. The
# projects are in the solution, so test-dotnet runs these tests too; this target
# does not need calling from it.
# ---------------------------------------------------------------------------
VERIFIABLE_CLIENTS_TESTS := $(REPO_ROOT)/dotnet/tools/VerifiableClients/VerifiableClients.Tests/VerifiableClients.Tests.csproj

test-verifiable-clients-dotnet: build-dotnet
	$(DOTNET) test -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 $(VERIFIABLE_CLIENTS_TESTS)

# ---------------------------------------------------------------------------
# The Confluent.Kafka NuGet package.
#
# pack-dotnet packs dotnet/artifacts/package/Confluent.Kafka.<version>.nupkg with
# this machine's own native library only (.semaphore/pack-nupkg.sh --dev). It is
# checked as a release package is (check-nupkg.py), except for the platform
# floors (glibc 2.28, macOS 11.0) a local build does not meet: a package to test
# the packaging, never one to release. The release package, with the natives of
# all five RIDs, is packed by semaphore.yml's "Release (.NET): pack" block.
#
# package-check-dotnet installs that package from a local feed into a project
# outside the repository, with an empty NuGet cache, and runs the smoke program
# on net10.0 and as a .NET 8 application (net8.0, run on .NET 10, which loads the
# package's netstandard2.0 assembly) (.semaphore/test-nupkg.sh --smoke): what the release's
# package verification runs, less the unit tests against the package, the Linux
# distribution containers and the self-contained publish. CI runs it in the
# macOS verify-dotnet job. The version is <Version> in Directory.Build.props;
# `dotnet pack` without the scripts fails, as the package needs its natives.
# ---------------------------------------------------------------------------
PACKAGE_DIR := $(REPO_ROOT)/dotnet/artifacts/package

pack-dotnet:
	$(MAKE) -C $(RUST_PROJECT_ROOT) build-cdylib
	rm -rf $(PACKAGE_DIR)
	cd $(REPO_ROOT) && sh .semaphore/pack-nupkg.sh --dev $(PACKAGE_DIR)

package-check-dotnet: pack-dotnet
	cd $(REPO_ROOT) && sh .semaphore/test-nupkg.sh --smoke $(PACKAGE_DIR)

# ---------------------------------------------------------------------------
# Native AOT check of the library (its net10.0 and netstandard2.0 builds).
#
# tools/AotSmoke is published with PublishAot for this machine's runtime, with the
# whole Confluent.Kafka assembly rooted (TrimmerRootAssembly): the AOT compiler
# analyzes every member of the library, and any trim or AOT warning fails the
# publish (TreatWarningsAsErrors). It catches what the library's own analyzers
# (IsAotCompatible) cannot see, such as a warning silenced with #pragma. It is
# published twice, against the library's net10.0 build and, with
# -p:ConfluentKafkaNetStandard=true, against its netstandard2.0 build, the one a .NET 8
# Native AOT application compiles, which the analyzers do not check. Each
# published executable then runs, and fails on a check that does not hold.
#
# Outside the solution, as a Native AOT publish needs the platform's C toolchain
# (Xcode's command line tools on macOS; clang on Linux), so
# `dotnet format $(SOLUTION)` does not reach it: check-dotnet formats it. Depends
# on build-dotnet, as the executables P/Invoke the native library it builds
# (CLAUDE.md §7.1); $(CARGO_PROFILE_PROP) makes the publish copy that library. No
# test selection applies: like the builds, the check runs in full.
# ---------------------------------------------------------------------------
AOT_SMOKE := $(REPO_ROOT)/dotnet/tools/AotSmoke/AotSmoke.csproj
AOT_SMOKE_OUT := $(REPO_ROOT)/dotnet/artifacts/aot-smoke

test-aot-dotnet: build-dotnet
	$(DOTNET) publish -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 --use-current-runtime $(AOT_SMOKE) -o $(AOT_SMOKE_OUT)/net10.0
	$(DOTNET) publish -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 --use-current-runtime -p:ConfluentKafkaNetStandard=true $(AOT_SMOKE) -o $(AOT_SMOKE_OUT)/netstandard2.0
	$(AOT_SMOKE_OUT)/net10.0/AotSmoke
	$(AOT_SMOKE_OUT)/netstandard2.0/AotSmoke

# ---------------------------------------------------------------------------
# gRPC-server unit tests (M18/P1, PLAN §7.1): the chaos-harness service
# (ChaosWorkloadServiceImpl and the shared Chaos/* plumbing) driven over
# MockProducer / MockConsumer through its internal client-factory seam. No broker.
#
# ⚠ A LOCAL GATE, NOT RUN IN CI (PLAN Q2, matching Python, whose chaos and gRPC
# servers have no tests in CI either). `test-dotnet` deliberately does NOT call
# this target, and neither the root Makefile nor any .semaphore job references
# it: run `make -C dotnet test-grpc-server-dotnet` by hand for server changes.
#
# Like the soak, both projects sit outside the solution, so `dotnet format
# $(SOLUTION)` never reaches them; hence the two explicit format passes. The
# server P/Invokes the same native, hence build-dotnet first (CLAUDE.md §7.1).
#
# net10.0 only: the server's one target framework, which the test project targets
# alone.
# ---------------------------------------------------------------------------
GRPC_SERVER_PROJECT := $(REPO_ROOT)/dotnet/grpc-server/Confluent.Kafka.GrpcServer.csproj
GRPC_SERVER_TESTS := $(REPO_ROOT)/dotnet/tests/Confluent.Kafka.GrpcServer.UnitTests/Confluent.Kafka.GrpcServer.UnitTests.csproj

test-grpc-server-dotnet: build-dotnet
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(GRPC_SERVER_TESTS)
	$(DOTNET) format $(GRPC_SERVER_PROJECT) --verify-no-changes
	$(DOTNET) format $(GRPC_SERVER_TESTS) --verify-no-changes
	$(DOTNET) test -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 $(GRPC_SERVER_TESTS)

# ---------------------------------------------------------------------------
# Performance suite. Kept OUT of the solution (like grpc-server), so
# `test-dotnet` never drags it into the functional gate — the
# p99 budgets must not fail under the unit suite's contention. Invoked by path.
#
# It holds the v3 exe (PerfV3, our binding), the v2 exe (PerfV2, the
# confluent-kafka-dotnet baseline), the client-agnostic PerformanceCommon, the
# CRC-32 self-check and the in-suite broker smoke (test-integration-perf-dotnet).
# CLIENT_VERSION selects the exe: 3 (default) = PerfV3, 2 = PerfV2. PerfV2 and
# PerfV3 are never in one sln (both are the `Confluent.Kafka` assembly); each is
# built/run by path.
# ---------------------------------------------------------------------------
PERF_DIR := $(REPO_ROOT)/dotnet/tests/Performance
PERF_TESTS := $(PERF_DIR)/Confluent.Kafka.PerformanceTests/Confluent.Kafka.PerformanceTests.csproj
PERF_V3 := $(PERF_DIR)/PerfV3
PERF_V2 := $(PERF_DIR)/PerfV2
# TFM the manual perf runs execute on (the perf projects' one TFM).
PERF_TFM ?= net10.0
# Cross-language client selector: 3 = our binding -> PerfV3 (default); 2 = ckd -> PerfV2.
CLIENT_VERSION ?= 3

.PHONY: perf-unit-test-dotnet producer-perf-test-dotnet consumer-perf-test-dotnet test-integration-perf-dotnet

# The perf suite's broker-free automated gate: the CRC-32 self-check
# (built_in_partitioner.rs golden vectors) plus the engine-level tests (readiness gate,
# async-producer cancellation, 64-bit message count, PerfEnv's empty-value check). No
# broker, no client — runs on net10.0. The empty-value check runs the PerfV3 exe as a
# child process that stops in its configuration, before it makes a client, so this
# target builds PerfV3 first, as test-integration-perf-dotnet does.
#
# Confluent.Kafka.PerformanceTests also holds the broker smokes. The --filter
# EXCLUDES that one class rather than naming the broker-free ones, so a new
# broker-free test file is covered here automatically.
perf-unit-test-dotnet: build-dotnet
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(PERF_V3)/PerfV3.csproj
	$(call selected_run,--section dotnet.performance --dotnet --dotnet-filter 'FullyQualifiedName!~PerfV3SmokeTests' -- $(DOTNET) test -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 $(PERF_TESTS) {})

# Env-driven producer/consumer benchmarks (manual; need a reachable broker via
# BOOTSTRAP_SERVERS). CLIENT_VERSION selects the exe: 3 (default) = PerfV3 (our
# binding), 2 = PerfV2 (ckd baseline). The v3 exe P/Invokes our native, so it does
# the two-stage native build first; the v2/ckd exe needs no native
# (ckd carries its own librdkafka). Configure the run via the shared env-var
# contract (TOPIC_NAME, VALUE_SIZE, LIMIT_RPS, ASYNC, P99_LIMIT_MS, ...).
#
# The native build is its own recipe line, ahead of the `case`, rather than a
# `3)` branch of it: GNU make executes every line that contains `$(MAKE)` even
# under `make -n`, so folding it into the `case` would make a dry run actually
# `dotnet run` the benchmark.
producer-perf-test-dotnet:
	@if [ "$(CLIENT_VERSION)" = "3" ]; then $(MAKE) -C $(RUST_PROJECT_ROOT) build-cdylib; fi
	@case "$(CLIENT_VERSION)" in \
	  3) MODE=producer $(DOTNET) run -c $(DOTNET_CONFIG) -f $(PERF_TFM) --project $(PERF_V3) ;; \
	  2) MODE=producer $(DOTNET) run -c $(DOTNET_CONFIG) -f $(PERF_TFM) --project $(PERF_V2) ;; \
	  *) echo "producer-perf-test-dotnet: CLIENT_VERSION=$(CLIENT_VERSION) unsupported (2=PerfV2/ckd, 3=PerfV3/our binding)" >&2; exit 1 ;; \
	esac

consumer-perf-test-dotnet:
	@if [ "$(CLIENT_VERSION)" = "3" ]; then $(MAKE) -C $(RUST_PROJECT_ROOT) build-cdylib; fi
	@case "$(CLIENT_VERSION)" in \
	  3) MODE=consumer $(DOTNET) run -c $(DOTNET_CONFIG) -f $(PERF_TFM) --project $(PERF_V3) ;; \
	  2) MODE=consumer $(DOTNET) run -c $(DOTNET_CONFIG) -f $(PERF_TFM) --project $(PERF_V2) ;; \
	  *) echo "consumer-perf-test-dotnet: CLIENT_VERSION=$(CLIENT_VERSION) unsupported (2=PerfV2/ckd, 3=PerfV3/our binding)" >&2; exit 1 ;; \
	esac

# In-suite v3 perf smoke (xUnit over the Kafka test server). v3-ONLY gate (PerfV2 is
# manual-comparison only, never in this smoke). Two-stage native build first, then
# build the PerfV3 exe (the smoke subprocess-launches PerfV3 by path, reusing the
# running test's config+TFM), then run the smoke on net10.0, the suite's one TFM.
# Wired into `verify` (mirroring python/'s perf stage).
#
# A latency smoke run at a fixed low rate (100 rps, p99 budget), like the Rust
# perf tests, so it runs on the RUST_PROFILE library (debug by default) as the
# other binding tests do; the PerfV2 / CLIENT_VERSION=2 benchmarks stay on
# the shipped library (release-cdylib).
test-integration-perf-dotnet:
	$(MAKE) -C $(RUST_PROJECT_ROOT) $(RUST_BUILD_TARGET)
	$(call selected_run,--section dotnet.performance -- $(MAKE) -C $(RUST_PROJECT_ROOT) test-server)
	$(DOTNET) build -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) $(PERF_V3)/PerfV3.csproj
	$(call selected_run,--section dotnet.performance --dotnet -- $(DOTNET) test -c $(DOTNET_CONFIG) $(CARGO_PROFILE_PROP) -f net10.0 $(PERF_TESTS) {})
