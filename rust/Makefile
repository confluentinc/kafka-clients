# Rust client targets: `make -C rust <target>` from the repository root, or
# `make <target>` from this directory. The root's cross-language targets call
# them the same way.
#
# Every cargo command runs from this directory: rust-toolchain.toml and
# .cargo/config.toml (the `xtask` alias) are looked up from the current
# directory, so `cargo --manifest-path rust/Cargo.toml` from elsewhere would
# lose both. `make -C rust` changes into it first, so the recipes below can
# call cargo directly.
ARCH := $(shell uname -m)

ifeq ($(ARCH),x86_64)
  # x86-64-v3 (Haswell+, ~2013): faster than baseline, portable across v3 hosts.
  # Not for the library the packages ship (build-cdylib), which any x86_64 CPU runs.
  RUSTFLAGS_NATIVE = -C target-cpu=x86-64-v3
else
  # Other arches (e.g. aarch64): default target-cpu is already the portable baseline.
  RUSTFLAGS_NATIVE =
endif

# macOS perf p99 budget (ms), used by test-integration-perf-macos.
MACOS_P99_LIMIT_MS ?= 150

# `cargo test` through the test selection (`cargo xtask selected-cargo-test`):
# while TEST_SELECTION names a selection file made for the working tree (the
# root's `select-tests`), only the tests it selects run; otherwise this is
# plain `cargo test`. `--section` names the part of the file that applies: `rust`
# for the Rust suites, the binding's own section for its gRPC arm.
CARGO_TEST = cargo xtask selected-cargo-test --section rust --
CARGO_TEST_GRPC_PYTHON = cargo xtask selected-cargo-test --section python.grpc --
CARGO_TEST_GRPC_C = cargo xtask selected-cargo-test --section c.integration --
CARGO_TEST_GRPC_DOTNET = cargo xtask selected-cargo-test --section dotnet.grpc --
CARGO_TEST_DOTNET_EXAMPLES = cargo xtask selected-cargo-test --section dotnet.examples --

# The tag of the gRPC images the multilanguage arms run; tests/common/backend_pool.rs
# reads it from the environment (see the root Makefile).
MULTILANG_IMAGE_TAG ?= dev
export MULTILANG_IMAGE_TAG

.PHONY: build build-integration-tests build-all-features build-cdylib header \
	devel-build devel-build-integration-tests devel-build-all-features build-tests-all-features \
	test test-all-features test-all-features-ssl test-all-features-sasl-ssl test-integration-broker-4.4 \
	test-integration test-integration-plaintext test-integration-ssl test-integration-sasl-ssl \
	test-integration-grpc-python test-integration-grpc-c test-integration-grpc-dotnet \
	test-integration-grpc-python-native test-integration-grpc-c-native test-integration-grpc-dotnet-native \
	test-integration-grpc-dotnet-native-aot test-integration-admin-examples-dotnet \
	test-integration-grpc-js test-integration-grpc-js-native chaos-javascript \
	test-integration-perf test-integration-perf-macos producer-perf-test verify verify-macos \
	format-check check-generated lint clippy-default-features test-ssl-factory-default-features doc-check package-check check-api-compat audit bump-version install-rust-analyzer clean

build:
	RUSTFLAGS="$(RUSTFLAGS_NATIVE)" cargo build --features ffi --release
build-integration-tests:
	RUSTFLAGS="$(RUSTFLAGS_NATIVE)" cargo build --features ffi,integration-tests --release
build-all-features:
	RUSTFLAGS="$(RUSTFLAGS_NATIVE)" cargo build --all-features --release

# The C bindings header alone, target/include/confluent_kafka_bindings.h, for
# the Node.js client's rule linter, which reads it and links nothing. build.rs
# writes it under the `ffi` feature, and build scripts run under `cargo check`
# too, so a check build writes the same header, byte for byte, as
# `build-all-features`, in about a third of the time (51 s against 167 s,
# clean). It is a file target: up to date while the header is newer than what
# cbindgen reads (src/, cbindgen.toml) and what decides how it runs (build.rs,
# Cargo.toml, Cargo.lock), so it costs nothing after a check made it.
# cbindgen leaves a header whose content did not change untouched, so the
# recipe touches it. After a source edit a build that wrote no new header
# leaves it older than the edit, and the next `header` makes a check build
# again; the content is the same either way. A header removed while the build
# script's own inputs did not change would not be written again, so the recipe
# then marks cbindgen.toml changed first, and fails if no header came out.
HEADER = target/include/confluent_kafka_bindings.h
HEADER_INPUTS = $(shell find src -type f) cbindgen.toml build.rs Cargo.toml Cargo.lock
header: $(HEADER)
$(HEADER): $(HEADER_INPUTS)
	@if [ ! -f $@ ]; then touch cbindgen.toml; fi
	cargo check --all-features --lib
	touch -c $@
	@test -f $@ || { echo "cargo check wrote no $@" >&2; exit 1; }

# The library the C binding, the Python wheel and the .NET package link: the C
# API with every codec, TLS and SCRAM, the platform verifier as the default
# trust store and no `webpki-roots`, so the Mozilla bundle is not compiled in. It has its own cargo
# profile, `release-cdylib` (the release optimizations), so it lands in
# target/release-cdylib/ and no release build with another feature set replaces
# it. c/, python/ and dotnet/ build against it with RUST_PROFILE /
# PROFILE=release-cdylib (the root's `build`, the benchmarks, dotnet's pack),
# .semaphore/build-ffi-library.sh the wheel's library and, through
# build-dotnet-native.sh, the Linux and macOS .NET package's,
# .semaphore/build-dotnet-native.ps1 the Windows ones (it reads the
# CDYLIB_FEATURES line below), and python/soak/build.sh the soak client's. Their
# tests link the debug all-features library (`devel-build-all-features`), where
# `platform-verifier` is on too and wins over `webpki-roots`, so they test the
# same trust store. It is built without RUSTFLAGS_NATIVE, for the target's
# baseline CPU, so the packages run on any x86_64 CPU, as librdkafka's do: the
# code that gains most from AVX2 (aws-lc's assembly, memchr) chooses it at run
# time from the CPU it finds.
CDYLIB_FEATURES = ffi,gzip,snappy,lz4,zstd,aws-lc-rs,rustls,platform-verifier
build-cdylib:
	cargo build --profile release-cdylib --no-default-features --features $(CDYLIB_FEATURES)

devel-build:
	RUSTFLAGS="$(RUSTFLAGS_NATIVE)" cargo build --features ffi
devel-build-integration-tests:
	RUSTFLAGS="$(RUSTFLAGS_NATIVE)" cargo build --features ffi,integration-tests
# The debug library the binding tests link: exactly the library unit that
# `build-tests-all-features` builds, uplifted to target/debug/, so after the Rust
# tests this compiles nothing. Three things make it the same unit: the `test`
# profile (line-tables-only debug info, see Cargo.toml), no RUSTFLAGS, and a test
# target, `integration`, whose dev-dependencies change the features of shared
# dependencies (resolver 2), and so the library. A plain `cargo build
# --all-features` differs in all three and compiles the library a second time.
devel-build-all-features:
	cargo build --all-features --profile test --lib --test integration

# The one build of the Rust verify jobs: the debug, all-features build of the
# library, its unit and integration tests and the examples, which
# `test-all-features` and `test-integration-perf` then reuse. It also writes the
# generated protocol code under target/debug/build that `check-generated` reads.
# No RUSTFLAGS: the tests run without them, and different RUSTFLAGS would make
# cargo compile everything a second time.
build-tests-all-features:
	cargo test --all-features --no-run

test: build
	# --workspace, not the root package alone: `cargo test` from the root only
	# builds and tests `confluent-kafka-rust`, so `generator` (the wire-protocol
	# code generator, 57 tests), `xtask`, `consumer-perf` and
	# `multilanguage-test-server` were never exercised by any gate. Feature
	# unification is not a hazard here: only `consumer-perf` depends on the root
	# package and it takes default features, so neither `integration-tests` nor
	# `ffi` is activated by the extra members.
	$(CARGO_TEST) --workspace
	# And once more with `ffi` on: `src/ffi` is behind `#[cfg(feature = "ffi")]`,
	# so the C FFI modules' own unit tests (~500 across producer, consumer and
	# admin) are invisible to the run above. Not `--workspace --features ffi`:
	# `ffi` is a root-package feature the other members do not declare, so a
	# second root-only invocation is both simpler and sufficient.
	$(CARGO_TEST) --features ffi

# The whole Rust test suite, compiled with every feature but running only the
# native-Rust tests: unit tests, the functional integration suite, and the
# `__rust` arm of the multilanguage suite. Every container-backed arm carries the
# `__grpc_` infix, so one `--skip __grpc` excludes all of them at once -- and any
# gRPC backend added later is excluded automatically rather than silently
# joining a job that has no image for it.
#
# The feature stays ON rather than being dropped, because it is the *compile*
# that matters: with `multilanguage-tests` off, the gRPC harness
# (`backend_pool`, the gRPC factories, `multilanguage_consumer`,
# `multilanguage_producer`) is not built, and the test macros expand only their
# `__rust` arms, so the harness silently rots whenever the client API changes.
# Compiling it here catches that immediately, for the cost of one compile and no
# test runtime.
#
# Only the non-Rust backends are filtered, and only at runtime: they are the
# ones needing prebuilt gRPC images and a container per test. The CI "gRPC arm"
# jobs of each binding run them (`test-integration-grpc-python` /
# `test-integration-grpc-c` below, driven by python/'s and c/'s
# `test-integration`), so this job never builds Docker images it never starts.
#
# `__rust` is kept deliberately and costs nothing extra: its macro arm uses
# `RustNativeFactory` directly -- no container, no gRPC hop -- so it needs no
# image. It is also the control case for the other arms: a `__grpc_python` failure
# where `__rust` passes points at the binding or the bridge, not at the client
# or the harness.
#
# The second line runs the unit tests of the build tooling, `xtask` and the
# message `generator`: `--all-features` from the root runs the root package
# only, so without it a stale generator or xtask test (Critic 115 R1) stays red
# without failing `verify`.
#
# Part of the root `verify` (through `test`) and of `verify` below, and the CI
# PLAINTEXT Rust job.
# It builds nothing in release: no test runs a release artifact. The binding
# test jobs reuse the same debug build (`devel-build-all-features`).
test-all-features: build-tests-all-features
	$(CARGO_TEST) --all-features -- --skip __grpc
	$(CARGO_TEST) -p xtask -p generator

# Functional integration tests only. The performance tests live in their own
# `performance` cargo test target (tests/performance/main.rs), so `--test
# integration` cannot schedule them alongside the functional suite.
test-integration: build-integration-tests
	# admin_examples_test runs the example binaries, which `--test` does not build.
	cargo build --examples
	$(CARGO_TEST) --features integration-tests --test integration
	# The integration tests that drive crate internals live in the lib test
	# binary (src/integration_tests), since those types are not public API.
	$(CARGO_TEST) --features integration-tests --lib -- integration_tests::

# ── Protocol-parameterized functional integration runs ───────────────────
#
# Every broker the harness starts exposes PLAINTEXT / SSL / SASL_PLAINTEXT /
# SASL_SSL listeners simultaneously, so INTEGRATION_TEST_PROTOCOL selects which
# listener the whole suite's native clients connect over — the port and the
# matching security keys are filled in centrally by TestContext::configure /
# apply_security (tests/common/test_context.rs). This is the librdkafka-style
# "run the whole suite once per protocol" model, adapted to our one-cluster,
# all-listeners harness.
#
# `test-integration` above (no env var) is equivalent to the plaintext run.
# These run the `integration` test binary and the in-crate integration tests
# (src/integration_tests) and are intended for local use.
# CI runs the full suite through test-all-features-{ssl,sasl-ssl} below.
#
# INTEGRATION_TEST_BROKER_TAG selects the apache/kafka image tag every
# integration run starts (default 4.2.0, tests/common/kafka_cluster.rs), e.g.
# `INTEGRATION_TEST_BROKER_TAG=4.4.0-rc4 make test-integration` runs the suite
# against a newer broker. It combines with INTEGRATION_TEST_PROTOCOL.
test-integration-plaintext: build-integration-tests
	cargo build --examples
	INTEGRATION_TEST_PROTOCOL=plaintext $(CARGO_TEST) --features integration-tests --test integration
	INTEGRATION_TEST_PROTOCOL=plaintext $(CARGO_TEST) --features integration-tests --lib -- integration_tests::
test-integration-ssl: build-integration-tests
	cargo build --examples
	INTEGRATION_TEST_PROTOCOL=ssl $(CARGO_TEST) --features integration-tests --test integration
	INTEGRATION_TEST_PROTOCOL=ssl $(CARGO_TEST) --features integration-tests --lib -- integration_tests::
test-integration-sasl-ssl: build-integration-tests
	cargo build --examples
	INTEGRATION_TEST_PROTOCOL=sasl_ssl $(CARGO_TEST) --features integration-tests --test integration
	INTEGRATION_TEST_PROTOCOL=sasl_ssl $(CARGO_TEST) --features integration-tests --lib -- integration_tests::

# ── Whole native-Rust test suite, per protocol (no format/lint/perf) ──────
#
# The same test selection as `test-all-features` (unit tests + the
# functional integration suite + the `__rust` multilanguage arms; perf is
# `test = false` so it is never scheduled), but with the client connections
# driven over the SSL / SASL_SSL listener via INTEGRATION_TEST_PROTOCOL.
#
# These are what the SSL / SASL_SSL CI jobs run, so those jobs exercise the
# entire suite over their listener rather than only the `integration` binary.
# They deliberately OMIT format-check, clippy and the performance tail that
# `verify` wraps around `test-all-features`: those checks are
# protocol-independent, so running them once in the PLAINTEXT job is enough.
# (The unit tests are protocol-independent too and so overlap the PLAINTEXT
# run; they are kept here so a job failure points at one whole suite, not a
# subset.)
test-all-features-ssl:
	INTEGRATION_TEST_PROTOCOL=ssl $(MAKE) test-all-features
test-all-features-sasl-ssl:
	INTEGRATION_TEST_PROTOCOL=sasl_ssl $(MAKE) test-all-features

# The 4.4 broker leg: the integration tests that skip themselves on the default
# 4.2.0 broker image (kafka_cluster::broker_release() gates), run against
# apache/kafka 4.4.0 so they run somewhere in CI. They are the share consumer
# suites (the 4.4-only DLQ, rack-aware and added-partitions tests, the 4.3+
# group-config and lag tests, the `_assignment_interval_*` arms), the
# assignment-interval arms of the consumer max-size bounce test, and the 4.3+
# quota-config test. Only these, and only over the PLAINTEXT listener: Java's
# gating is by broker release, not by protocol, and the whole binary on a
# second broker version would double the job's broker memory (the share suites
# alone peak at ~6 GiB of containers). The filters are libtest substrings, so
# the plain-named tests of a gated pair also run here and skip themselves.
BROKER_4_4_TESTS = share_consumer \
	consumer_bounce_test::test_async_consumer_receives_fatal_exception_when_group_passes_max_size \
	admin_bootstrap_controllers_test::test_quota_configs_is_read_only_should_be_false
test-integration-broker-4.4:
	INTEGRATION_TEST_BROKER_TAG=4.4.0 INTEGRATION_TEST_PROTOCOL=plaintext \
		$(CARGO_TEST) --features integration-tests --test integration -- $(BROKER_4_4_TESTS)

# ── Per-backend multilanguage integration tests ──────────────────────────
#
# The `multilanguage_test!` / `multilanguage_consumer_test!` macros expand each
# case into one test per backend, named `<case>__rust`, `<case>__grpc_python`,
# `<case>__grpc_python_async`, `<case>__grpc_c` and (producer, consumer and admin)
# `<case>__grpc_js`. So a backend is selectable
# with a plain libtest name filter -- no cargo feature or env var needed.
#
# The shared `__grpc_` infix is what lets `test-all-features` exclude every
# container-backed arm with a single `--skip __grpc`; `__rust` deliberately
# lacks it.
#
# `__grpc_python` also matches `__grpc_python_async` (the latter contains it),
# which is intended: both exercise the Python binding, one through the sync API
# and one through the asyncio one. To run only the sync binding, add
# `--skip __grpc_python_async`.
#
# The `__rust` arm is not a target here: it needs no gRPC image and already runs
# as part of `test-all-features` / `verify`.
#
# These only run the tests: the binding's gRPC image must already be built,
# which is what python/'s and c/'s `test-integration` do before calling them.
test-integration-grpc-python:
	$(CARGO_TEST_GRPC_PYTHON) --all-features --test integration -- __grpc_python

test-integration-grpc-c:
	$(CARGO_TEST_GRPC_C) --all-features --test integration -- __grpc_c

# The same arms with each gRPC server run as a native host process instead of a
# container (MULTILANG_BACKEND_MODE=native; see tests/common/backend_pool.rs).
# The servers must already be built under target/grpc-native/, which python/'s
# and c/'s `test-integration-native` do before calling these.
test-integration-grpc-python-native:
	MULTILANG_BACKEND_MODE=native \
		$(CARGO_TEST_GRPC_PYTHON) --all-features --test integration -- __grpc_python

test-integration-grpc-c-native:
	MULTILANG_BACKEND_MODE=native \
		$(CARGO_TEST_GRPC_C) --all-features --test integration -- __grpc_c

# ── The .NET-backend arms ─────────────────────────────────────────────────
#
# The same pair for the .NET binding: the container arm, run by dotnet/'s
# `test-integration` after it builds the two .NET gRPC images, and the native
# arm, run by dotnet/'s `test-integration-native` after its `grpc-native` builds
# the server under target/grpc-native/dotnet.
#
# The `__grpc_dotnet` filter matches both the sync (`__grpc_dotnet`) and async
# (`__grpc_dotnet_async`) backends -- exactly as `__grpc_python` matches both
# python arms -- so one target covers both dotnet gRPC images. To run only the
# sync backend, add `--skip __grpc_dotnet_async`.

test-integration-grpc-dotnet:
	$(CARGO_TEST_GRPC_DOTNET) --all-features --test integration -- __grpc_dotnet

test-integration-grpc-dotnet-native:
	MULTILANG_BACKEND_MODE=native \
		$(CARGO_TEST_GRPC_DOTNET) --all-features --test integration -- __grpc_dotnet

# The same arms against the Native AOT executable dotnet/'s `grpc-native-aot`
# builds under target/grpc-native/dotnet-aot, which the harness runs without the
# dotnet host.
test-integration-grpc-dotnet-native-aot:
	MULTILANG_BACKEND_MODE=native \
	MULTILANG_DOTNET_GRPC_SERVER=$(CURDIR)/target/grpc-native/dotnet-aot/Confluent.Kafka.GrpcServer \
		$(CARGO_TEST_GRPC_DOTNET) --all-features --test integration -- __grpc_dotnet

# ── The JavaScript-backend arms ───────────────────────────────────────────
#
# The same pair for the Node.js binding: the container arm, run by javascript/'s
# `test-integration-grpc` after it builds the javascript gRPC image, and the
# native arm, run by the root `test-integration-javascript-native` after the root
# `build-grpc-native-javascript` builds the addon and checks the gRPC packages
# `npm ci` installs in javascript/node_modules, where the server loads them.
#
# The binding has a producer, a consumer and an admin client, so
# `multilanguage_test!`, `multilanguage_consumer_test!` and
# `multilanguage_admin_test!` each have a `__grpc_js` arm, and
# javascript/grpc-server/grpc_server.js registers ProducerService,
# ConsumerService (grpc_consumer.js) and AdminService (grpc_admin.js).
#
# THE SKIPS BELOW ARE FOR JAVASCRIPT ONLY. They are defined once, in
# JS_GRPC_SKIPS, and used only by the two targets below, which only ever run
# __grpc_js, so no other backend loses coverage. They come in blocks, one per
# reason, each saying why its scenarios cannot pass on this backend (a core or
# C FFI limit, or a feature the JS binding leaves out by its rules) and the
# condition for removing it.
#
# Block 1, the producer's transaction tests. The JS producer has no
# transaction surface (initTransactions /
# beginTransaction / sendOffsetsToTransaction / commitTransaction /
# abortTransaction), so grpc-server/grpc_server.js leaves the five transaction
# RPCs out and they answer gRPC UNIMPLEMENTED (the bodies that read back
# through a consumer have the ConsumerService of grpc-server/grpc_consumer.js).
# Every `multilanguage_test!`
# case that calls the transaction API is listed, one per line, by its module:
# the producer transaction suite but its idempotent-producer case
# (test_producer_id_expiration_with_no_transactions, which runs), the bounce
# test and the transactional producer's authentication failure.
# REMOVE them when the JS producer implements transactions.
#
# Every `multilanguage_consumer_test!` scenario passes on this backend, so none
# has a block.
#
# With all of them gone, remove JS_GRPC_SKIPS (the definition below and its uses in
# test-integration-grpc-js and test-integration-grpc-js-native).
#
# Plain `cargo test`, with the other arms' features: the test selection has no
# section for the JavaScript arm, so the arm runs whole whatever TEST_SELECTION
# names.
JS_GRPC_SKIPS = --skip client_authentication_failure_test::test_transactional_producer_with_invalid_credentials \
	--skip producer_transactions_test::test_abort_transaction_timeout \
	--skip producer_transactions_test::test_aborted_transaction_records_are_discarded \
	--skip producer_transactions_test::test_bump_transactional_epoch_with_tv2_disabled \
	--skip producer_transactions_test::test_bump_transactional_epoch_with_tv2_enabled \
	--skip producer_transactions_test::test_commit_transaction_timeout \
	--skip producer_transactions_test::test_consecutively_run_init_transactions \
	--skip producer_transactions_test::test_consume_transform_produce_with_offsets \
	--skip producer_transactions_test::test_consume_transform_produce_with_offsets_tv0 \
	--skip producer_transactions_test::test_consume_transform_produce_with_offsets_tv1 \
	--skip producer_transactions_test::test_delayed_fetch_includes_aborted_transaction \
	--skip producer_transactions_test::test_empty_abort_after_commit \
	--skip producer_transactions_test::test_failure_to_fence_epoch_tv1 \
	--skip producer_transactions_test::test_failure_to_fence_epoch_tv2 \
	--skip producer_transactions_test::test_fatal_error_after_invalid_producer_id_mapping_with_tv1 \
	--skip producer_transactions_test::test_fatal_error_after_invalid_producer_id_mapping_with_tv2 \
	--skip producer_transactions_test::test_fence_after_producer_commit \
	--skip producer_transactions_test::test_fence_before_producer_commit \
	--skip producer_transactions_test::test_fencing_on_commit \
	--skip producer_transactions_test::test_fencing_on_send \
	--skip producer_transactions_test::test_fencing_on_send_offsets \
	--skip producer_transactions_test::test_fencing_on_transaction_expiration \
	--skip producer_transactions_test::test_idempotent_produce_survives_a_forced_epoch_bump \
	--skip producer_transactions_test::test_init_transactions_timeout \
	--skip producer_transactions_test::test_multiple_markers_one_leader \
	--skip producer_transactions_test::test_offset_metadata_in_send_offsets_to_transaction \
	--skip producer_transactions_test::test_read_committed_consumer_should_not_see_undecided_data \
	--skip producer_transactions_test::test_send_offsets_to_transaction_timeout \
	--skip producer_transactions_test::test_send_offsets_with_group_metadata \
	--skip producer_transactions_test::test_transaction_after_producer_id_expires_with_tv1 \
	--skip producer_transactions_test::test_transaction_after_producer_id_expires_with_tv2 \
	--skip producer_transactions_test::test_transaction_after_transaction_id_expires_but_producer_id_remains \
	--skip producer_transactions_test::test_transaction_with_and_without_send \
	--skip producer_transactions_test::test_transaction_with_and_without_send_tv0 \
	--skip producer_transactions_test::test_transaction_with_and_without_send_tv1 \
	--skip producer_transactions_test::test_transaction_with_invalid_send_and_end_txn_request_sent \
	--skip producer_transactions_test::test_transaction_with_invalid_send_and_end_txn_request_sent_tv0 \
	--skip producer_transactions_test::test_transaction_with_invalid_send_and_end_txn_request_sent_tv1 \
	--skip producer_transactions_test::test_transactional_producer_single_broker_max_in_flight_one \
	--skip producer_transactions_test::test_transactional_records_are_visible_only_after_commit \
	--skip transactions_bounce_test::test_with_group_metadata

test-integration-grpc-js:
	cargo test --all-features --test integration -- __grpc_js \
		$(JS_GRPC_SKIPS)

test-integration-grpc-js-native:
	MULTILANG_BACKEND_MODE=native \
		cargo test --all-features --test integration -- __grpc_js \
		$(JS_GRPC_SKIPS)

# ── Chaos runs of the JavaScript producer and consumer ───────────────────
#
# `cargo xtask chaos` (tests/chaos/README.md) on the harness's dedicated
# three-broker cluster, each run ending in the conservation verdict: first
# with the Node.js producer (`producer:javascript`, served by
# javascript/grpc-server/grpc_server.js) and the Rust consumer, then with the
# Rust producer and the Node.js consumer (`consumer:javascript`), each under
# two schedules:
#
#   - leader movement without broker restarts: a preferred-leader change and a
#     partition reassignment every cycle, at replication factor 2 so the
#     reassignment moves data onto the third broker (Java's producer retries
#     the NOT_LEADER_OR_FOLLOWER errors it meets with a metadata refresh);
#   - an unclean broker roll (SIGKILL) under the workload's idempotent producer
#     (acks=all, enable.idempotence=true): every acknowledged record is read
#     back once, in order, per partition.
#
# The JavaScript backend runs in its container (the root
# `chaos-javascript`, after `build-grpc-images-javascript`) or as a host
# process (the root `chaos-javascript-native`, MULTILANG_BACKEND_MODE=native,
# after `build-grpc-native-javascript`). A long run, so neither is part of
# `verify` or of a pull request's CI; .semaphore/chaos-javascript.yml runs the
# container form as a scheduled task (service.yml).
CHAOS_JAVASCRIPT_WORKLOADS = --workload producer:javascript --workload consumer:rust --reports
CHAOS_JAVASCRIPT_CONSUMER_WORKLOADS = --workload producer:rust --workload consumer:javascript --reports

chaos-javascript:
	cargo xtask chaos $(CHAOS_JAVASCRIPT_WORKLOADS) --no-broker-roll --change-leader \
		--reassign-partitions --replication-factor 2 --cycles 3
	cargo xtask chaos $(CHAOS_JAVASCRIPT_WORKLOADS) --unclean --cycles 3
	cargo xtask chaos $(CHAOS_JAVASCRIPT_CONSUMER_WORKLOADS) --no-broker-roll --change-leader \
		--reassign-partitions --replication-factor 2 --cycles 3
	cargo xtask chaos $(CHAOS_JAVASCRIPT_CONSUMER_WORKLOADS) --unclean --cycles 3

# The admin examples test (tests/integration/admin_examples_test.rs) against the
# .NET examples instead of the Rust ones: run by dotnet/'s
# `test-examples-integration-dotnet`, which builds them first and passes their
# path in ADMIN_EXAMPLES_DOTNET. The Rust examples run in test-integration,
# test-integration-{plaintext,ssl,sasl-ssl} and test-all-features.
test-integration-admin-examples-dotnet:
	ADMIN_EXAMPLES_LANGUAGE=dotnet \
		$(CARGO_TEST_DOTNET_EXAMPLES) --all-features --test integration -- admin_examples_test::

# Performance integration tests. Separated from the functional suites because
# they assert latency and throughput budgets: run concurrently with ~138
# functional tests they contend for CPU, memory and Docker, and their p99
# budgets fail for reasons unrelated to the code under test. Expects an
# otherwise-idle machine.
#
# They run in debug, as the other tests do. `--all-features` matches the build
# of `build-tests-all-features`, so only the `performance` binary is compiled
# here; the features add only code these tests do not use.
test-integration-perf: build-tests-all-features
	$(CARGO_TEST) --all-features --test performance -- --nocapture

# macOS variant; the perf tail uses MACOS_P99_LIMIT_MS.
test-integration-perf-macos:
	P99_LIMIT_MS=$(MACOS_P99_LIMIT_MS) $(MAKE) test-integration-perf

# The Rust gate: one debug all-features build of the tests (the one the binding
# jobs also link), the checks, the tests, then the perf suite; nothing in
# release, since no Rust test runs a release artifact. The build comes before
# check-generated, which reads its generated code. CI runs the checks in their
# own jobs ("Rust additional checks") and the tests and perf in
# "verify-rust (Linux amd64) — plaintext".
verify: build-tests-all-features format-check check-generated lint test-all-features
	$(MAKE) test-integration-perf

# The macOS gate, whose perf tail uses MACOS_P99_LIMIT_MS.
verify-macos: build-tests-all-features format-check check-generated lint test-all-features
	$(MAKE) test-integration-perf-macos

# Env-driven producer performance benchmark. Configure via environment
# variables (BOOTSTRAP_SERVERS, VALUE_SIZE, LIMIT_RPS, TEST_DURATION_SECONDS,
# COMPRESSION_TYPE, P99_LIMIT_MS, ...); writes metrics.jsonl for plot_metrics.py.
# Keep in sync with the other producer performance tests in the project.
producer-perf-test: build
	cargo xtask producer-perf-test

format-check:
	cargo xtask format-check

# Checks that the message specs copied into generator/messages match the kafka
# submodule's, the generated protocol code's formatting, and that the
# checked-in error-code tables are current; it reads the build's output, so it
# follows a build in every verify target.
check-generated:
	cargo xtask check-generated

# LINT_ARGS goes to `cargo xtask lint`: CI passes
# `--without-default-features-clippy` and runs that pass in another job, through
# `clippy-default-features`.
LINT_ARGS ?=
lint:
	cargo xtask lint $(LINT_ARGS)

# The clippy pass over the default features alone; `lint` runs it too unless
# LINT_ARGS leaves it out.
clippy-default-features:
	cargo xtask clippy-default-features

# The trust-store tests with the default features, so with Mozilla's root
# certificates (`webpki-roots`) alone: every other Rust test job builds
# `--all-features`, where `platform-verifier` wins. CI runs it in the doc-check
# job, which already builds the default features for clippy.
test-ssl-factory-default-features:
	cargo test --lib ssl_factory

# Build the rustdoc of every workspace crate with warnings denied, so a broken
# or private intra-doc link fails CI instead of surfacing only when someone
# runs `cargo doc`. The doctests themselves run as part of `cargo test`.
doc-check:
	RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features

# Package the crate as it would be published, fail if the compressed `.crate`
# is above 3 MiB, and build a fresh project that depends on it.
# `--locked`: a Cargo.lock that does not match the manifests fails here, on the
# pull request, rather than in the release, which packages with `--locked`.
package-check:
	cargo --locked xtask package-check

# Compare the Rust API (cargo-semver-checks) and the C ABI (libabigail's
# abidiff) with a release tag, by default the highest one not above the
# Cargo.toml version; a breaking change fails unless that version allows it.
# API_COMPAT_BASELINE=<tag> picks another tag. Needs both tools installed and
# the tags fetched; not part of `make verify`.
check-api-compat:
	cargo xtask api-compat

# Audit Cargo.lock, which covers every crate of the workspace, against the
# RustSec advisory database with cargo-audit. A vulnerable dependency fails;
# an unmaintained, unsound or yanked one is only reported. cargo-audit fetches
# the database on each run, so a new advisory can fail it with no change here.
# Needs network access and cargo-audit (`cargo install cargo-audit --locked`);
# not part of `make verify`.
audit:
	@command -v cargo-audit >/dev/null 2>&1 || { echo "cargo-audit not found: install it with 'cargo install cargo-audit --locked'" >&2; exit 1; }
	cargo audit

# Sets one version on the crates and Python packages released together, in
# each one's syntax: `make bump-version VERSION=0.3.0-rc.1` writes 0.3.0-rc.1
# in the Cargo manifests and 0.3.0rc1 in the Python packages. PYTHON_VERSION
# (PEP 440, e.g. 4.4.0.post1) gives the Python packages another version.
# Python versions only move up, so a lower one is refused (rfc/versioning.md):
# PYTHON_VERSION is required whenever VERSION's PEP 440 form is below the
# current Python version (python/pyproject.toml). DOTNET_VERSION (semver, e.g.
# 4.4.0-beta.1) sets the .NET package's version (dotnet/Directory.Build.props),
# which stays as it is without it and only moves up too; JAVASCRIPT_VERSION
# (semver, 4.0.0 or higher, e.g. 4.4.0-beta.2) likewise sets the Node.js
# package's version (javascript/package.json and package-lock.json). To change
# only one of those, give VERSION and PYTHON_VERSION their current values. The recipe reads them
# from its environment ("$$VERSION"), never through $(VERSION), so make pastes no
# value into the shell. make still expands $(...) in a value given on its
# command line, so a caller passing values it did not write (the Semaphore
# Task) checks them and passes them in the environment instead.
#
# The [Unreleased] section of rust/CHANGELOG.md, python/CHANGELOG.md and,
# with DOTNET_VERSION, dotnet/CHANGELOG.md becomes the section of the version
# the crate, the Python package or the .NET package moves to (a dev build
# too), dated today in PST. First an agent fills in the
# entries the section is missing, from the commits since the package's last
# release tag. As for the test selection (see the root Makefile), AGENT is any
# command taking Claude Code's options, by default a local Claude Code, run
# with AGENT_MODEL and only the read-only tools; it answers with the section,
# which must keep every line it had, and nothing is written when it fails.
# BUMP_VERSION_FLAGS takes `--timeout <seconds>` (1200 by default), or
# `--no-agent` to release the sections as they are. The release of a
# pre-release (1.1.0 after 1.1.0-rc.1) makes no new section: it renames the
# pre-release's, with the [Unreleased] entries folded in.
AGENT ?= claude
AGENT_MODEL ?= opus
BUMP_VERSION_FLAGS ?=

bump-version:
	@test -n "$$VERSION" || { echo "usage: make bump-version VERSION=X.Y.Z[-alpha.N|-beta.N|-dev.N|-rc.N] [PYTHON_VERSION=PEP440] [DOTNET_VERSION=SEMVER] [JAVASCRIPT_VERSION=SEMVER] [AGENT=COMMAND] [AGENT_MODEL=MODEL] [BUMP_VERSION_FLAGS='--timeout SECONDS'|--no-agent]" >&2; exit 2; }
	cargo xtask bump-version "$$VERSION" $${PYTHON_VERSION:+--python-version "$$PYTHON_VERSION"} $${DOTNET_VERSION:+--dotnet-version "$$DOTNET_VERSION"} $${JAVASCRIPT_VERSION:+--javascript-version "$$JAVASCRIPT_VERSION"} $(if $(filter --no-agent,$(BUMP_VERSION_FLAGS)),,--agent "$(AGENT)" --model "$(AGENT_MODEL)") $(BUMP_VERSION_FLAGS)

# Opt-in editor/AI-assistant tooling setup: installs the rust-analyzer
# component for the toolchain pinned in rust-toolchain.toml, and, if the
# `claude` CLI is on PATH, the matching Claude Code LSP plugin. Not a
# prerequisite of `build`/`test` -- not every contributor's editor or
# workflow needs rust-analyzer, so this is run by hand.
install-rust-analyzer:
	rustup component add rust-analyzer
	@if command -v claude >/dev/null 2>&1; then \
		claude plugin install rust-analyzer-lsp@claude-plugins-official; \
	else \
		echo "claude CLI not found on PATH, skipping Claude Code rust-analyzer-lsp plugin install"; \
	fi

clean:
	cargo clean
