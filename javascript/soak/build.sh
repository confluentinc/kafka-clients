#!/usr/bin/env bash
#
# Copyright 2026 Confluent Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Build a pinned version of the Rust client and its Node.js binding in place,
# for the soak to run from (run.sh).
#
# Ported from python/soak/build.sh. The source resolution (--src / --ref), the
# cargo step, the post-build test gate and the build manifest are the same;
# the binding's build is what differs:
#
#   1. No virtualenv: `npm ci` installs javascript/'s devDependencies (the
#      TypeScript compiler, the OpenTelemetry SDK the soak exports with, Jest),
#      then `make -C javascript build` builds the addon (node-gyp) and compiles
#      the TypeScript into dist/, which the soak client loads.
#   2. By default the addon links the library STATICALLY, as the npm package's
#      addon does (CONFLUENT_KAFKA_LINK=static,
#      .semaphore/build-javascript-native.sh): the soak runs the one file a
#      user installs, built from the library the package ships.
#   3. The checks are the soak's own Jest tests, and that the soak client
#      loads the addon just built, from this tree, rather than another one.
#
# Two source modes, both required:
#   --ref <git-ref>   clone/fetch the repository and check out <git-ref>
#   --src <dir>       build an existing source tree in place
#
# The local-directory mode is not a convenience: the repository cannot be
# cloned on the soak box (the GitHub org's IP allow list blocks it), so the
# sources arrive by `git archive` over ssh.
#
# Ordering is mandatory. The addon compiles against
# rust/target/include/confluent_kafka_bindings.h and links libconfluent_kafka
# from CONFLUENT_KAFKA_LIB_DIR, so cargo must run first. This mirrors the root
# Makefile's `build-javascript`.

set -euo pipefail

usage() {
    cat <<'EOF'
Usage:
  build.sh --src <dir>  [--profile release|debug] [--link static|dynamic]
                        [--sha <sha>] [--label <text>]
  build.sh --ref <ref>  [--repo <url|path>] [--workdir <dir>]
                        [--profile release|debug] [--link static|dynamic]
                        [--label <text>]

Options:
  --src <dir>       Build this source tree in place (e.g. an unpacked
                    `git archive`).
  --ref <ref>       Git ref (tag, branch or SHA) to build.
  --repo <url|path> Repository to clone for --ref. Defaults to the origin of
                    the tree this script lives in.
  --workdir <dir>   Where --ref clones to. Default: ./soak-build.
  --profile <p>     release (default: the library the npm package ships,
                    built by `make -C rust build-cdylib`) or debug.
  --link <l>        static (default: the addon carries the library, as the
                    npm package's addon does) or dynamic (the addon loads
                    libconfluent_kafka from the build tree, by rpath).
  --sha <sha>       Commit the sources correspond to. REQUIRED in practice for
                    --src builds of a tree with no .git (an unpacked archive),
                    which is otherwise untraceable.
  --label <text>    Free-form build label recorded alongside the sha.
  -h, --help        This message.

Environment:
  NODE, NPM         The Node.js and npm to build with. Default: node and npm
                    from PATH (bootstrap.sh installs the pinned ones in
                    ~/.node/bin). run.sh's SOAK_NODE should be the same node.

Writes <source>/javascript/soak/build-manifest.json (git SHA, toolchain
versions, build time), which soakclient.js logs at startup so a two-week run is
traceable to an exact commit.
EOF
}

SRC_DIR=""
GIT_REF=""
REPO=""
WORKDIR="$(pwd)/soak-build"
PROFILE="release"
LINK="static"
SHA_OVERRIDE=""
BUILD_LABEL=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --src)     SRC_DIR="$2"; shift 2 ;;
        --ref)     GIT_REF="$2"; shift 2 ;;
        --repo)    REPO="$2"; shift 2 ;;
        --workdir) WORKDIR="$2"; shift 2 ;;
        --profile) PROFILE="$2"; shift 2 ;;
        --link)    LINK="$2"; shift 2 ;;
        --sha)     SHA_OVERRIDE="$2"; shift 2 ;;
        --label)   BUILD_LABEL="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "ERROR: unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

if [[ -n "$SRC_DIR" && -n "$GIT_REF" ]]; then
    echo "ERROR: --src and --ref are mutually exclusive" >&2
    exit 2
fi
if [[ -z "$SRC_DIR" && -z "$GIT_REF" ]]; then
    echo "ERROR: one of --src or --ref is required" >&2
    usage >&2
    exit 2
fi
if [[ "$PROFILE" != "release" && "$PROFILE" != "debug" ]]; then
    echo "ERROR: --profile must be 'release' or 'debug'" >&2
    exit 2
fi
if [[ "$LINK" != "static" && "$LINK" != "dynamic" ]]; then
    echo "ERROR: --link must be 'static' or 'dynamic'" >&2
    exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NODE="${NODE:-node}"
NPM="${NPM:-npm}"

# ---------------------------------------------------------------------------
# 1. Resolve the source tree
# ---------------------------------------------------------------------------
if [[ -n "$GIT_REF" ]]; then
    if [[ -z "$REPO" ]]; then
        REPO="$(git -C "$SCRIPT_DIR" remote get-url origin 2>/dev/null || true)"
        if [[ -z "$REPO" ]]; then
            echo "ERROR: --ref needs --repo (this tree has no 'origin' remote)" >&2
            exit 2
        fi
    fi
    mkdir -p "$WORKDIR"
    ROOT="$WORKDIR/kafka-clients"
    if [[ -d "$ROOT/.git" ]]; then
        echo ">>> Fetching $REPO in $ROOT"
        git -C "$ROOT" fetch --all --tags --prune
    else
        echo ">>> Cloning $REPO into $ROOT"
        git clone "$REPO" "$ROOT"
    fi
    echo ">>> Checking out $GIT_REF"
    git -C "$ROOT" checkout --detach "$GIT_REF"
    # Submodules are deliberately NOT initialised, as python/soak/build.sh
    # explains: neither is a prerequisite of the library's build.
else
    ROOT="$SRC_DIR"
    if [[ ! -f "$ROOT/rust/Cargo.toml" || ! -f "$ROOT/javascript/package.json" ]]; then
        echo "ERROR: $ROOT does not look like the client source tree" \
             "(no rust/Cargo.toml or javascript/package.json)" >&2
        exit 2
    fi
    echo ">>> Building the source tree at $ROOT in place"
fi
# The physical path: node resolves a module's path through symlinks, and the
# addon check below compares the path it reports with this one.
ROOT="$(cd "$ROOT" && pwd -P)"

JS_DIR="$ROOT/javascript"
SOAK_DIR="$JS_DIR/soak"
SOAKCLIENT="$JS_DIR/verifiable_clients/soak/soakclient.js"
if [[ ! -f "$SOAKCLIENT" || ! -d "$SOAK_DIR" ]]; then
    echo "ERROR: $SOAKCLIENT or $SOAK_DIR not found — is this source tree too old?" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 2. Node.js: the version package.json's engines field asks for
# ---------------------------------------------------------------------------
if ! command -v "$NODE" >/dev/null 2>&1 || ! command -v "$NPM" >/dev/null 2>&1; then
    echo "ERROR: no $NODE or $NPM on PATH. Run bootstrap.sh, or put the pinned" \
         "Node.js on PATH (export PATH=\"\$HOME/.node/bin:\$PATH\")" >&2
    exit 1
fi
echo ">>> Node.js $("$NODE" --version) ($(command -v "$NODE")), npm $("$NPM" --version)"
"$NODE" -e '
const wanted = require(process.argv[1]).engines.node;
const match = /^>=(\d+)\.(\d+)\.(\d+)$/.exec(wanted);
if (match === null) {
  console.error(`>>> WARNING: cannot check engines.node ${JSON.stringify(wanted)}; not checked`);
  process.exit(0);
}
const have = process.versions.node.split(".").map(Number);
const need = match.slice(1).map(Number);
for (let i = 0; i < 3; i++) {
  if (have[i] > need[i]) break;
  if (have[i] < need[i]) {
    console.error(`ERROR: Node.js ${process.versions.node} is older than package.json requires (${wanted})`);
    process.exit(1);
  }
}
' "$JS_DIR/package.json"

# ---------------------------------------------------------------------------
# 3. Build the Rust client with the FFI feature
#
# Produces rust/target/<cargo profile>/libconfluent_kafka.{a,so,dylib} and
# rust/target/include/confluent_kafka_bindings.h. A release build is the library
# the npm package's addon links (and the Python wheel and the NuGet package
# ship), `make -C rust build-cdylib` in target/release-cdylib/, when the source
# tree has that target; an older ref builds `cargo build --features ffi
# --release`, as python/soak/build.sh does.
# ---------------------------------------------------------------------------
CARGO_PROFILE="$PROFILE"
if [[ "$PROFILE" == "release" ]] && grep -q '^build-cdylib:' "$ROOT/rust/Makefile"; then
    CARGO_PROFILE="release-cdylib"
    echo ">>> make -C rust build-cdylib"
    make -C "$ROOT/rust" build-cdylib
else
    CARGO_ARGS=(build --features ffi)
    [[ "$PROFILE" == "release" ]] && CARGO_ARGS+=(--release)
    echo ">>> cargo ${CARGO_ARGS[*]}"
    ( cd "$ROOT/rust" && cargo "${CARGO_ARGS[@]}" )
fi

LIB_DIR="$ROOT/rust/target/$CARGO_PROFILE"
if [[ "$LINK" == "static" ]]; then
    LIB_GLOB="$LIB_DIR/libconfluent_kafka.a"
else
    LIB_GLOB="$LIB_DIR/libconfluent_kafka.so $LIB_DIR/libconfluent_kafka.dylib"
fi
# shellcheck disable=SC2086  # LIB_GLOB is a list of candidate paths
if ! ls $LIB_GLOB >/dev/null 2>&1; then
    echo "ERROR: no libconfluent_kafka for a $LINK link in $LIB_DIR after the cargo build" >&2
    exit 1
fi
if [[ ! -f "$ROOT/rust/target/include/confluent_kafka_bindings.h" ]]; then
    echo "ERROR: rust/target/include/confluent_kafka_bindings.h missing after the cargo build" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 4. The binding: its devDependencies, then the addon and dist/
#
# --include=dev, whatever NODE_ENV says: the build needs the TypeScript
# compiler, and the soak's export needs the OpenTelemetry SDK, both
# devDependencies.
# ---------------------------------------------------------------------------
echo ">>> npm ci (javascript/)"
( cd "$JS_DIR" && "$NPM" ci --include=dev --no-audit --no-fund )

echo ">>> make -C javascript build (CONFLUENT_KAFKA_LINK=$LINK CONFLUENT_KAFKA_LIB_DIR=$LIB_DIR)"
make -C "$JS_DIR" build NODE="$NODE" NPM="$NPM" \
    CONFLUENT_KAFKA_LINK="$LINK" CONFLUENT_KAFKA_LIB_DIR="$LIB_DIR"

# Fail loudly here rather than three days into a soak. The package resolves its
# addon from a platform package first and from native/build/Release/ second
# (src/internal/native_loader.ts), so a stray platform package would run the
# soak on another build while this one passed every check. NODE_DEBUG makes the
# package say which file it loaded; it must be the one just built.
EXPECTED_ADDON="$JS_DIR/native/build/Release/confluent-kafka-javascript.node"
if ! load_output="$(cd "$JS_DIR" && NODE_DEBUG=confluent_kafka "$NODE" -e 'require(process.argv[1]);' "$SOAKCLIENT" 2>&1)"; then
    printf '%s\n' "$load_output" >&2
    echo ">>> ERROR: $NODE cannot load $SOAKCLIENT (its own error is above)" >&2
    exit 1
fi
ADDON="$(printf '%s\n' "$load_output" | sed -n 's/^.*addon loaded from //p' | head -n 1)"
if [[ -z "$ADDON" ]]; then
    printf '%s\n' "$load_output" >&2
    echo ">>> ERROR: could not tell which addon the soak client loads (no 'addon" \
         "loaded from' line under NODE_DEBUG=confluent_kafka)" >&2
    exit 1
fi
if [[ "$ADDON" != "$EXPECTED_ADDON" ]]; then
    echo ">>> ERROR: the soak client loads $ADDON, not the addon just built" \
         "($EXPECTED_ADDON)" >&2
    exit 1
fi
echo ">>> soakclient.js loads OK, with the addon just built: $ADDON"

# The soak's unit tests need no broker, so there is no reason for a build to hand
# over an artifact whose accounting, topic creation or supervisor is broken.
echo ">>> jest: the soak's tests"
( cd "$JS_DIR" && "$NODE" node_modules/.bin/jest --ci \
    verifiable_clients/test/soakclient.test.js \
    verifiable_clients/test/soak_run_sh.test.js \
    --selectProjects verifiable-clients )

# ---------------------------------------------------------------------------
# 5. Manifest — logged by soakclient.js at startup
# ---------------------------------------------------------------------------
MANIFEST="$SOAK_DIR/build-manifest.json"
GIT_SHA="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
GIT_DESCRIBE="$(git -C "$ROOT" describe --tags --always --dirty 2>/dev/null || echo unknown)"
GIT_BRANCH="$(git -C "$ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"

# An unpacked archive has no .git, so `rev-parse` yields "unknown" and the
# manifest cannot identify the commit, defeating its entire purpose in exactly
# the mode the README recommends. --sha supplies it; without it, say so loudly
# here AND in the manifest, so the soak's startup log repeats the warning for
# the next two weeks.
SHA_SOURCE="git"
if [[ -n "$SHA_OVERRIDE" ]]; then
    if [[ "$GIT_SHA" != "unknown" && "$GIT_SHA" != "$SHA_OVERRIDE" ]]; then
        echo ">>> WARNING: --sha $SHA_OVERRIDE disagrees with the tree's own git" \
             "HEAD $GIT_SHA; recording the override and keeping both." >&2
        SHA_SOURCE="--sha (overrides git HEAD $GIT_SHA)"
    else
        SHA_SOURCE="--sha"
    fi
    GIT_SHA="$SHA_OVERRIDE"
fi

TRACEABLE=true
if [[ "$GIT_SHA" == "unknown" ]]; then
    TRACEABLE=false
    SHA_SOURCE="none"
    cat >&2 <<'WARNEOF'

>>> ############################################################
>>> WARNING: this build is NOT traceable to a commit.
>>>
>>> The source tree has no git metadata and no --sha was given, so
>>> the manifest cannot say which commit is being soaked. If this
>>> run finds a bug in two weeks, nobody will know what to fix.
>>>
>>> Re-run with:  build.sh --src <dir> --sha <commit> [--label <text>]
>>> ############################################################

WARNEOF
fi

# Asked in rust/, where cargo ran, so that rustup picks the toolchain that built
# the library: the one rust/rust-toolchain.toml pins. Asked anywhere else, they
# name rustup's default toolchain, which need not be that one.
RUSTC_VERSION="$(cd "$ROOT/rust" && rustc --version 2>/dev/null || echo unknown)"
CARGO_VERSION="$(cd "$ROOT/rust" && cargo --version 2>/dev/null || echo unknown)"

# Written by node, not by interpolating into a quoted literal: BUILD_LABEL is
# operator-supplied (--label) and a `"` in it would break the JSON (and so
# could one in GIT_BRANCH). Every value goes through the environment rather
# than into the script text, so none of them can inject anything.
MANIFEST_GIT_SHA="$GIT_SHA" \
MANIFEST_GIT_SHA_SOURCE="$SHA_SOURCE" \
MANIFEST_TRACEABLE="$TRACEABLE" \
MANIFEST_BUILD_LABEL="$BUILD_LABEL" \
MANIFEST_GIT_DESCRIBE="$GIT_DESCRIBE" \
MANIFEST_GIT_BRANCH="$GIT_BRANCH" \
MANIFEST_GIT_REF_REQUESTED="${GIT_REF:-<local source>}" \
MANIFEST_SOURCE_ROOT="$ROOT" \
MANIFEST_CARGO_PROFILE="$CARGO_PROFILE" \
MANIFEST_ADDON_LINK="$LINK" \
MANIFEST_RUSTC_VERSION="$RUSTC_VERSION" \
MANIFEST_CARGO_VERSION="$CARGO_VERSION" \
MANIFEST_NPM_VERSION="$("$NPM" --version)" \
MANIFEST_LIB_DIR="$LIB_DIR" \
MANIFEST_ADDON="$ADDON" \
MANIFEST_BUILD_TIME_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
MANIFEST_BUILD_HOST="$(hostname)" \
MANIFEST_PATH="$MANIFEST" \
"$NODE" -e '
const e = process.env;
const manifest = {
  git_sha: e.MANIFEST_GIT_SHA,
  git_sha_source: e.MANIFEST_GIT_SHA_SOURCE,
  traceable: e.MANIFEST_TRACEABLE === "true",
  build_label: e.MANIFEST_BUILD_LABEL,
  git_describe: e.MANIFEST_GIT_DESCRIBE,
  git_branch: e.MANIFEST_GIT_BRANCH,
  git_ref_requested: e.MANIFEST_GIT_REF_REQUESTED,
  source_root: e.MANIFEST_SOURCE_ROOT,
  cargo_profile: e.MANIFEST_CARGO_PROFILE,
  addon_link: e.MANIFEST_ADDON_LINK,
  rustc_version: e.MANIFEST_RUSTC_VERSION,
  cargo_version: e.MANIFEST_CARGO_VERSION,
  node_version: process.versions.node,
  node_path: process.execPath,
  npm_version: e.MANIFEST_NPM_VERSION,
  lib_dir: e.MANIFEST_LIB_DIR,
  addon: e.MANIFEST_ADDON,
  build_time_utc: e.MANIFEST_BUILD_TIME_UTC,
  build_host: e.MANIFEST_BUILD_HOST,
};
require("node:fs").writeFileSync(e.MANIFEST_PATH, JSON.stringify(manifest, null, 2) + "\n");
'

echo ">>> Wrote $MANIFEST"
cat "$MANIFEST"

NODE_PATH_USED="$(command -v "$NODE")"
cat <<EOF

>>> Build complete.

    cd $SOAK_DIR
    cp ccloud.config.example ccloud.config               # then fill in endpoint + API key
    TESTID=<id> ./run.sh ccloud.config                   # 80 msg/s, 50 B payloads
    HI=true TESTID=<id> ./run.sh ccloud.config           # 1000 msg/s, 10 KB payloads

    run.sh runs \`node\` from PATH; built with $NODE_PATH_USED, so put its
    directory on PATH or set SOAK_NODE=$NODE_PATH_USED.

    To export the soak's metrics to the box's collector, as the other soaks do
    (127.0.0.1, not localhost, which may resolve to ::1, where the collector
    does not listen):

    OTEL_METRICS_EXPORTER=otlp OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \\
        TESTID=<id> ./run.sh ccloud.config

    Rolling is cluster-side: point bootstrap.servers at the rolled cluster.
    Override anything with SOAK_RATE=, SOAK_PAYLOAD_SIZE=, SOAK_VARIANT=;
    SOAK_JEMALLOC=true preloads jemalloc (see "Memory allocator" in
    ./run.sh --help for why the default stays off).
EOF
