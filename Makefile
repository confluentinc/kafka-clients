# Cross-language Makefile. Each language owns its targets in its own Makefile
# -- rust/, c/, python/, dotnet/ -- run as `make -C <language> <target>`, and
# each builds what it needs first (the Rust library, its submodule, its venv).
# This one holds only what spans several languages or the whole repository:
# the combined builds and gates, the git submodules and hooks, the version
# bump and the test selection.
#
# `$(MAKE)` is spelled out in every delegating recipe line rather than hidden
# in a variable: GNU make only treats a line as a recursive make -- passing
# down the -j jobserver, -n, -k -- when `$(MAKE)` appears in it literally. The
# languages run as recipe lines, one after the other, so their builds of the
# shared Rust library never overlap.

# The tag of the five gRPC images of the multilanguage harness
# (confluent-kafka-rust/{python,python-async,c,dotnet,dotnet-async}-grpc-server).
# python/Makefile, c/Makefile and dotnet/Makefile build them under it and
# rust/tests/common/backend_pool.rs runs them under it (the variable reaches
# cargo through the environment). Set it per worktree, e.g.
# `MULTILANG_IMAGE_TAG=mlconv-1234 make build-grpc-images`, so concurrent
# sessions on one host do not overwrite each other's images.
MULTILANG_IMAGE_TAG ?= dev
export MULTILANG_IMAGE_TAG

.PHONY: build build-all devel-build build-grpc-images clean-grpc-images submodules init init-hooks \
	test test-integration-perf verify verify-commit verify-commit-checks bump-version \
	select-tests pre-push-test-selection clean-test-selection clean \
	build-javascript test-javascript test-javascript-except-grpc-arm test-javascript-unit lint-javascript test-lint-javascript verify-javascript \
	test-javascript-macos-docker verify-javascript-macos-docker test-javascript-bun test-javascript-deno \
	test-javascript-node-versions \
	build-grpc-images-javascript test-integration-javascript \
	test-integration-javascript-ssl test-integration-javascript-sasl-ssl \
	build-grpc-native-javascript test-integration-javascript-native \
	chaos-javascript chaos-javascript-native \
	pack-javascript package-check-javascript

build: init-hooks build-all

# The release builds, for packaging and the benchmarks: the C library and the
# Python binding over the library as it ships (rust/Makefile `build-cdylib`, in
# target/release-cdylib/: the platform verifier, no Mozilla bundle), one
# release build with fat LTO. The tests use devel-build. Like the other
# cross-language targets it first initialises every submodule (kafka/ included,
# which the code generator and the lints read); the language folders fetch only
# what they need.
build-all: submodules
	$(MAKE) -C c RUST_PROFILE=release-cdylib build
	$(MAKE) -C python PROFILE=release-cdylib build

# The debug builds the binding tests use. They link the debug all-features
# library (rust/Makefile `devel-build-all-features`), the library unit the Rust
# tests (`build-tests-all-features`) already build, so after the Rust tests it
# is a no-op.
devel-build: submodules
	$(MAKE) -C c devel-build
	$(MAKE) -C python build

# The per-language gRPC server Docker images of the multilanguage integration
# test harness (see design/history/MILESTONE-6/DESIGN-multilanguage-tests.md);
# each binding's `test-integration` builds its own.
build-grpc-images:
	$(MAKE) -C python grpc-image grpc-image-async
	$(MAKE) -C c grpc-image
	$(MAKE) -C dotnet grpc-image grpc-image-async

submodules:
	git submodule update --init --recursive

# Removes the five gRPC images that carry the current MULTILANG_IMAGE_TAG,
# e.g. a worktree's own tag once its work is done. The shared default `dev`
# images are left alone unless CLEAN_DEV_IMAGES=1, since other sessions on the
# host may be using them. The tag is checked and used with surrounding
# whitespace stripped, so "dev " is still dev, and anything that is not a
# Docker tag is refused.
CLEAN_IMAGE_TAG = $(strip $(MULTILANG_IMAGE_TAG))
clean-grpc-images:
	@case "$(CLEAN_IMAGE_TAG)" in \
		""|-*|.*|*[!A-Za-z0-9_.-]*) \
			echo "Refusing: '$(MULTILANG_IMAGE_TAG)' is not a Docker tag."; exit 1;; \
	esac
	@if [ "$(CLEAN_IMAGE_TAG)" = "dev" ] && [ "$(CLEAN_DEV_IMAGES)" != "1" ]; then \
		echo "Refusing to remove the shared :dev gRPC images; set MULTILANG_IMAGE_TAG, or CLEAN_DEV_IMAGES=1."; \
		exit 1; \
	fi
	-docker rmi confluent-kafka-rust/python-grpc-server:$(CLEAN_IMAGE_TAG) \
		confluent-kafka-rust/python-async-grpc-server:$(CLEAN_IMAGE_TAG) \
		confluent-kafka-rust/c-grpc-server:$(CLEAN_IMAGE_TAG) \
		confluent-kafka-rust/dotnet-grpc-server:$(CLEAN_IMAGE_TAG) \
		confluent-kafka-rust/dotnet-async-grpc-server:$(CLEAN_IMAGE_TAG)

# One-shot setup for a fresh clone or worktree: pulls down the git
# submodules (kafka source reference + Unity for the C unit tests), creates the
# Python venv with the development dependencies (python/'s `init`), and
# registers the git hooks (init-hooks). Run this before `make build` on a new
# checkout.
init: submodules init-hooks
	$(MAKE) -C python init

# Registers .githooks: pre-commit runs verify-commit, pre-push
# pre-push-test-selection.
init-hooks:
	@git config core.hooksPath .githooks
	@chmod +x .githooks/pre-commit .githooks/pre-push

# The Rust tests with every feature compiled (the native-Rust ones; the gRPC
# arms run with their binding), then the C and Python tests, and the Node.js
# client's tests that need no broker (test-javascript-unit).
test: submodules
	$(MAKE) -C rust test-all-features
	$(MAKE) -C c test
	$(MAKE) -C python test
	$(MAKE) test-javascript-unit

# The Rust, Python and .NET performance suites, one after the other: they
# assert latency budgets, so each needs the machine to itself. The .NET arm is
# the Docker-gated v3 smoke (it skips cleanly without Docker).
test-integration-perf:
	$(MAKE) -C rust test-integration-perf
	$(MAKE) -C python test-performance
	$(MAKE) -C dotnet test-integration-perf-dotnet

# The whole gate: the release builds, the Rust checks, the tests, the Python
# binding's checks (mypy --strict and the static checks) and the Node.js
# client's rule linter and its own tests (lint-javascript,
# test-lint-javascript). It runs no .NET target: `make -C dotnet verify` is
# the .NET gate.
verify: build
	$(MAKE) -C rust format-check check-generated lint
	$(MAKE) test
	$(MAKE) -C python check
	$(MAKE) lint-javascript
	$(MAKE) test-lint-javascript

# The pre-commit hook's verification. It first selects the tests the changes
# since the last commit can affect into its own .test-selection-commit.json
# (keeping a selection already made there at HEAD for the same working tree,
# see Test selection), then verifies with that selection. If the selection
# fails there is no file, and every test runs.
verify-commit: export TEST_SELECTION = .test-selection-commit.json
verify-commit:
	$(MAKE) select-tests BASE=HEAD SELECT_TESTS_FLAGS=--reuse || \
		echo "verify-commit: the test selection failed, so every test runs"
	$(MAKE) verify-commit-checks

# The C build first, which builds the debug Rust library that check-generated
# reads; then the Rust checks and integration tests, and the C tests.
verify-commit-checks: submodules
	$(MAKE) -C c devel-build
	$(MAKE) -C rust format-check check-generated lint test-integration
	$(MAKE) -C c test

# ── The Node.js client ───────────────────────────────────────────────────
#
# The Node.js client (javascript/). `verify` runs its build, its rule linter,
# its format check, its type checks (of the sources and of the tests) and its
# unit tests (test-javascript-unit, through `test`, and lint-javascript), so it
# needs Node.js 22.14 or newer and `npm ci` in
# javascript/ first (typescript and eslint are devDependencies); its
# broker-backed tests and gRPC arms run in CI's own jobs
# (test-javascript-except-grpc-arm, test-integration-javascript and
# verify-javascript-macos-docker, in .semaphore/semaphore.yml). Its build is the
# addon and the TypeScript library. javascript/Makefile expects the Rust library
# already built, so these targets build it first.
build-javascript:
	$(MAKE) -C rust build-all-features
	$(MAKE) -C javascript build

# Just the JavaScript gRPC image (producer, consumer and admin client). Like the C image it needs only
# the Rust release artifacts: javascript/Dockerfile.grpc builds the addon itself
# against the copied libconfluent_kafka.so. Not part of `build-grpc-images`,
# as the JavaScript client is not yet part of `build` either.
build-grpc-images-javascript:
	$(MAKE) -C rust build-all-features
	$(MAKE) -C javascript grpc-image

# The Node.js client's tests run through the test selection (see Test
# selection), which is read here and in rust/Makefile, never in
# javascript/Makefile: no file of the client may run an xtask
# (javascript/test/static/java_sources.test.js). So the root targets below run
# javascript/'s test targets one suite at a time:
#   - `$(call javascript_tests,<suite>,$(MAKE) <targets and variables>)` runs
#     javascript/'s targets when the selection selects javascript.<suite>, with
#     JEST_ARGS the test files and directories it selects, or JEST_ARGS as
#     given when it selects the whole suite;
#   - `$(call javascript_if,<suites>,<command>)` runs the command, run from
#     this directory, when it selects one of the suites, as for the build
#     they need.
# Without TEST_SELECTION both always run. Each call writes $(MAKE) itself, as
# make treats a line as a recursive make (for -n and the jobserver) only when
# $(MAKE) is in the recipe, not in a variable it expands. JAVASCRIPT_BUILT
# tells javascript/'s make that the build the recipe ran first is done: `-o`
# marks its build targets as made, so each test target does not rebuild the
# addon, and it is not passed on to javascript/'s own sub-makes.
javascript_tests = (cd rust && cargo -q xtask selected-run -C $(CURDIR)/javascript \
	--section javascript.$(1) --default '$(JEST_ARGS)' -- $(2) 'JEST_ARGS={}')
javascript_if = (cd rust && cargo -q xtask selected-run -C $(CURDIR) \
	$(foreach suite,$(1),--section javascript.$(suite)) -- $(2))
JAVASCRIPT_BUILT = -o build -o build-addon -o build-ts
JAVASCRIPT_SUITES = static unit memory typing typecheck verifiable_clients grpc_server integration stress

# The Node.js client's static, unit and typing tests, its broker-backed test
# against a scratch broker it starts with docker (or KAFKA_BOOTSTRAP_SERVERS
# when set), then the container gRPC multilanguage arm (Linux only; see
# test-integration-javascript), as python/'s and c/'s `test` end with theirs. The
# build needs the devDependencies (`npm ci` in javascript/): typescript compiles
# the library (javascript/src/**/*.ts -> javascript/dist/).
test-javascript: test-javascript-except-grpc-arm
	$(MAKE) test-integration-javascript

# test-javascript without the gRPC multilanguage arm, as c/'s and python/'s
# `verify-except-grpc-arm` are: the CI job "verify-javascript (Linux amd64) —
# plaintext". CI runs the arm in "verify-javascript (Linux amd64) — plaintext
# gRPC arm" (test-integration-javascript), the rule linter in
# "lint-javascript (Linux amd64)" (lint-javascript) and its tests in
# "test-lint-javascript (Linux amd64)" (test-lint-javascript): in one job, they
# took longer than its 30 minutes. The suites of javascript/'s
# test-except-grpc-arm, in its order, the short stress test last.
test-javascript-except-grpc-arm:
	$(call javascript_if,$(JAVASCRIPT_SUITES),$(MAKE) build-javascript)
	$(call javascript_tests,static,$(MAKE) $(JAVASCRIPT_BUILT) test-static)
	$(call javascript_tests,unit,$(MAKE) $(JAVASCRIPT_BUILT) test-unit)
	$(call javascript_tests,memory,$(MAKE) $(JAVASCRIPT_BUILT) test-memory)
	$(call javascript_tests,typing,$(MAKE) $(JAVASCRIPT_BUILT) test-typing)
	$(call javascript_tests,typecheck,$(MAKE) $(JAVASCRIPT_BUILT) check-api typecheck-tests typecheck-examples)
	$(call javascript_tests,verifiable_clients,$(MAKE) $(JAVASCRIPT_BUILT) test-verifiable-clients)
	$(call javascript_tests,grpc_server,$(MAKE) $(JAVASCRIPT_BUILT) test-grpc-server)
	$(call javascript_tests,integration,$(MAKE) $(JAVASCRIPT_BUILT) test-integration)
	$(call javascript_tests,stress,$(MAKE) $(JAVASCRIPT_BUILT) test-stress)

# The Node.js client's tests that need no broker, the part of `test` (and so
# of `verify`): the static tests (header conformance, the package layout, the
# release scripts), the unit tests, the memory probes (test-memory), and the
# type checks, `tsc --strict` over the sources (the build), over the type
# tests (test-typing, against the compiled declarations), over every test
# file (typecheck-tests) and over every example (typecheck-examples), with the
# interface check of the declarations and the exports map against the
# committed API report (check-api). The type check of
# the tests reads the compiled declarations, so it runs here, after the one
# build of dist/, never beside it: under `make -j` a second build would delete
# dist/ while these tests read it.
test-javascript-unit:
	$(call javascript_if,static unit memory typing typecheck,$(MAKE) build-javascript)
	$(call javascript_tests,static,$(MAKE) $(JAVASCRIPT_BUILT) test-static)
	$(call javascript_tests,unit,$(MAKE) $(JAVASCRIPT_BUILT) test-unit)
	$(call javascript_tests,memory,$(MAKE) $(JAVASCRIPT_BUILT) test-memory)
	$(call javascript_tests,typing,$(MAKE) $(JAVASCRIPT_BUILT) test-typing)
	$(call javascript_tests,typecheck,$(MAKE) $(JAVASCRIPT_BUILT) check-api typecheck-tests typecheck-examples)

# macOS variant of test-javascript: the unit and memory tests only, as
# python/'s `verify-macos` runs pytest test/unit only. On macOS the gRPC
# multilanguage arm runs natively instead (see verify-javascript-macos-docker).
test-javascript-macos-docker:
	$(call javascript_if,unit memory,$(MAKE) build-javascript)
	$(call javascript_tests,unit,$(MAKE) $(JAVASCRIPT_BUILT) test-unit)
	$(call javascript_tests,memory,$(MAKE) $(JAVASCRIPT_BUILT) test-memory)

# The Node.js client's unit and broker-backed tests on Bun and on Deno
# (javascript/'s test-bun and test-deno, whose TEST_RUNTIME, BUN_RUNTIME or
# DENO_RUNTIME, javascript/'s make expands): CI's "verify-javascript (Linux
# amd64) — bun" and "— deno" jobs. Each needs `npm ci` in javascript/ and its
# runtime on PATH, or BUN or DENO naming it; Node.js still builds the addon.
test-javascript-bun:
	$(call javascript_if,unit integration,$(MAKE) build-javascript)
	$(call javascript_tests,unit,$(MAKE) $(JAVASCRIPT_BUILT) test-unit 'TEST_RUNTIME=$$(BUN_RUNTIME)')
	$(call javascript_tests,integration,$(MAKE) $(JAVASCRIPT_BUILT) test-integration 'TEST_RUNTIME=$$(BUN_RUNTIME)')

test-javascript-deno:
	$(call javascript_if,unit integration,$(MAKE) build-javascript)
	$(call javascript_tests,unit,$(MAKE) $(JAVASCRIPT_BUILT) test-unit 'TEST_RUNTIME=$$(DENO_RUNTIME)')
	$(call javascript_tests,integration,$(MAKE) $(JAVASCRIPT_BUILT) test-integration 'TEST_RUNTIME=$$(DENO_RUNTIME)')

# The tests CI's "verify-javascript (Linux amd64) — node 24" and "— node 26"
# jobs run on the Node.js versions besides 22: the static, unit and typing
# tests and the broker-backed ones.
test-javascript-node-versions:
	$(call javascript_if,static unit typing integration,$(MAKE) build-javascript)
	$(call javascript_tests,static,$(MAKE) $(JAVASCRIPT_BUILT) test-static)
	$(call javascript_tests,unit,$(MAKE) $(JAVASCRIPT_BUILT) test-unit)
	$(call javascript_tests,typing,$(MAKE) $(JAVASCRIPT_BUILT) test-typing)
	$(call javascript_tests,integration,$(MAKE) $(JAVASCRIPT_BUILT) test-integration)

# The Node.js client's rule linter (ESLint, javascript/eslint.config.cjs, and
# the runner, javascript/scripts/lint_rules.js) and the format check; in
# test-lint-javascript, the linter's own tests (Jest's lint project). CI runs
# them in two jobs, so a finding of the rules and a broken linter test fail
# apart. ESLint is a devDependency, so `npm ci` in javascript/ first, as for
# the build. Both read the bindings header and the committed Java index
# (javascript/java-index.json, `cargo xtask java-index`), not the kafka
# submodule. The header comes from a check build (rust/Makefile `header`), not
# a release build: the same bytes, a third of the time, and nothing when a
# build has made it since the last source edit. Neither builds or reads
# javascript/dist/, so they may run beside the tests; the type check of the
# tests, which needs dist/, is in test-javascript-unit.
lint-javascript:
	$(MAKE) -C rust header
	$(MAKE) -C javascript lint-rules format-check

test-lint-javascript:
	$(MAKE) -C rust header
	$(MAKE) -C javascript test-lint

# Every Node.js check on one machine: the tests with the gRPC arm, the rule
# linter and its tests. CI runs them in four jobs (see
# test-javascript-except-grpc-arm).
verify-javascript: test-javascript lint-javascript test-lint-javascript

# macOS verify-javascript: the unit tests, then the gRPC multilanguage arm with
# the gRPC server as a native host process, as python/'s `verify-macos` does.
verify-javascript-macos-docker: test-javascript-macos-docker
	$(MAKE) test-integration-javascript-native

# The `__grpc_js` arm, the producer, consumer and admin scenarios. Self-skips off Linux, like the Python and C
# arms (the image copies the host-built Linux libconfluent_kafka.so); use
# `test-integration-javascript-native` there. Part of `verify-javascript`
# (through test-javascript), not of `verify`. CI runs it in
# "verify-javascript (Linux amd64) — plaintext gRPC arm". The test selection's
# javascript.grpc section gates the build and the image here, and the tests in
# rust/Makefile.
test-integration-javascript:
	$(call javascript_if,grpc,$(MAKE) -C rust build-all-features)
	$(call javascript_if,grpc,$(MAKE) -C javascript test-integration-grpc)

# The same arm over the SSL / SASL_SSL CONTAINER listeners (CTLSONLY :9100 /
# CSASLTLS :9101), which INTEGRATION_TEST_PROTOCOL selects
# (rust/tests/common/test_context.rs), as python/'s and c/'s
# `test-integration-ssl` and `test-integration-sasl-ssl` do. They inherit the
# non-Linux skip. They also run the Node.js client's own broker-backed tests
# over SSL and mTLS, and over SASL_PLAINTEXT and SASL_SSL with the
# StandardAuthorizer (javascript/'s test-integration-ssl and
# test-integration-sasl, each against a broker of its own).
test-integration-javascript-ssl:
	INTEGRATION_TEST_PROTOCOL=ssl $(MAKE) test-integration-javascript
	$(call javascript_if,integration_ssl,$(MAKE) -C rust build-all-features)
	$(call javascript_tests,integration_ssl,$(MAKE) test-integration-ssl)
test-integration-javascript-sasl-ssl:
	INTEGRATION_TEST_PROTOCOL=sasl_ssl $(MAKE) test-integration-javascript
	$(call javascript_if,integration_sasl,$(MAKE) -C rust build-all-features)
	$(call javascript_tests,integration_sasl,$(MAKE) test-integration-sasl)

# The `__grpc_js` arm with the gRPC server as a host process instead of a
# container (MULTILANG_BACKEND_MODE=native; see rust/tests/common/backend_pool.rs):
# only the broker runs in Docker. Used on macOS, where a container runs Linux
# and could only test the Linux build of the binding. The server needs nothing
# built for it: it runs from javascript/, with the gRPC packages `npm ci`
# installs in javascript/node_modules.
build-grpc-native-javascript: build-javascript
	$(MAKE) -C javascript grpc-native

test-integration-javascript-native:
	$(call javascript_if,grpc,$(MAKE) build-grpc-native-javascript)
	$(MAKE) -C rust test-integration-grpc-js-native

# The chaos runs of the Node.js producer and consumer (rust/Makefile `chaos-javascript`):
# the container backend, and the same runs with the server as a host process.
# Long and destructive to their own cluster, so not part of `verify`;
# .semaphore/chaos-javascript.yml runs the first as a scheduled task.
chaos-javascript: build-grpc-images-javascript
	$(MAKE) -C rust chaos-javascript

chaos-javascript-native: build-grpc-native-javascript
	MULTILANG_BACKEND_MODE=native $(MAKE) -C rust chaos-javascript

# The npm packages of the Node.js client, with this machine's addon only:
# pack-javascript packs them into javascript/build/pack, and
# package-check-javascript packs them, then installs them into a fresh project
# and runs the smoke program there, when the test selection selects
# javascript.package. See javascript/Makefile; the release packages are built
# by release.yml's "Release (JavaScript):" blocks.
pack-javascript:
	$(MAKE) -C rust build-all-features
	$(MAKE) -C javascript pack

package-check-javascript:
	$(call javascript_if,package,$(MAKE) -C rust build-all-features)
	$(call javascript_if,package,$(MAKE) -C javascript pack-check)

# `make bump-version VERSION=0.3.0-rc.1 [PYTHON_VERSION=...] [DOTNET_VERSION=...]
# [JAVASCRIPT_VERSION=...]` bumps the versions of the Rust crate, the Python
# wheels, the .NET package and the Node.js package, and releases the
# [Unreleased] section of the Rust, Python and .NET changelogs, after an agent
# (AGENT, AGENT_MODEL, as for the test selection below) has filled in their
# missing entries; `BUMP_VERSION_FLAGS=--no-agent` releases them as they are:
# see rust/Makefile. VERSION, PYTHON_VERSION, DOTNET_VERSION and
# JAVASCRIPT_VERSION reach the sub-make through its environment (make passes
# command-line variables down); this recipe never pastes them in.
bump-version:
	$(MAKE) -C rust bump-version AGENT="$(AGENT)" AGENT_MODEL="$(AGENT_MODEL)"

# ── Test selection ───────────────────────────────────────────────────────
#
# `make select-tests` gives an agent the changes from BASE (committed,
# uncommitted and untracked) and writes the tests they can affect, per
# language, to test-selection/test-selection-<HEAD>.json (or to
# $TEST_SELECTION, relative to this directory, when it names a .json file),
# together with the working tree it was made for, and deletes every file in
# test-selection/ but the four most recent. The agent is told to include a
# test whenever in doubt. Commit test-selection/ with the branch: the
# pre-push hook (pre-push-test-selection) does it, as a commit of its own,
# when a pushed HEAD has no selection made for it.
#
# A selection applies only where TEST_SELECTION names it, a file or the
# folder, of which the file made for the working tree applies: CI sets it to
# test-selection on a pull request build, `verify-commit` to its own
# .test-selection-commit.json, and it can be set by hand
# (`TEST_SELECTION=test-selection make test`). Then every test recipe
# (`test`, `verify`, the integration and performance targets, in Rust, C,
# Python, .NET and JavaScript) runs only the selected tests, and a suite the file leaves out does
# not run at all, but only while the working tree is the one the file was made
# for: after any other change, every test runs. Without TEST_SELECTION every
# test runs. A failed `select-tests` removes the previous file rather than
# leave it in force.
#
# AGENT is any command taking Claude Code's `--model`, `--restricted`,
# `--strict-mcp-config`, `--tools`, `--allowedTools`, `--disallowedTools` and
# `-p`: by default a local Claude Code, which reads the working tree, so
# uncommitted and untracked changes count. The agent only reads files and runs
# read-only git commands: restricted mode ignores the user's settings files, so
# only the read-only tools are allowed, and an agent that has not answered after
# SELECT_TESTS_FLAGS' `--timeout` (600 s by default) is stopped and the selection
# fails. rust/xtask/src/test_selection.rs describes the file's format.
AGENT ?= claude
AGENT_MODEL ?= opus
BASE ?= origin/master
# `--reuse` keeps a file made at HEAD that covers every current change.
SELECT_TESTS_FLAGS ?=

select-tests:
	cd rust && cargo xtask select-tests --base "$(BASE)" --agent "$(AGENT)" --model "$(AGENT_MODEL)" $(SELECT_TESTS_FLAGS)

# The pre-push hook's task, reading the pushed refs on standard input: when
# HEAD is pushed and its committed test-selection/ holds no selection made for
# it, it selects for HEAD, commits test-selection/ (with --no-verify), pushes
# that commit to PUSH_REMOTE (the remote git gives the hook) at the refs the
# push sends HEAD to, and fails the push, which git cannot extend with a commit
# made by its hook. The commit is pushed with GIT_PUSH_COMMAND, run by sh and
# followed by the remote and the refspecs (`GIT_PUSH_COMMAND=git_push_external`),
# or else `git push`; a ref the push forces gets a --force-with-lease on the
# commit git expected there. A working tree holding changes HEAD does not, or a
# failed selection, lets the push go on without one, and CI then runs every
# test. It builds only xtask's test-selection binary.
PUSH_REMOTE ?=

pre-push-test-selection:
	cd rust && cargo run -q --locked -p xtask --bin test-selection -- pre-push --remote "$(PUSH_REMOTE)" --base "$(BASE)" --agent "$(AGENT)" --model "$(AGENT_MODEL)"

# Removes the selections of test-selection/ and the .json file TEST_SELECTION
# names, if any.
clean-test-selection:
	rm -f test-selection/test-selection-*.json
	case "$${TEST_SELECTION:-}" in *.json) rm -f "$$TEST_SELECTION" ;; esac

clean:
	$(MAKE) -C rust clean
	$(MAKE) -C c clean
	$(MAKE) -C python clean
