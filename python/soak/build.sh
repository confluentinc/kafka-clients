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
# Build a pinned version of the Rust client and its Python bindings into a
# virtualenv the soak can run from.
#
# Two source modes, both required:
#   --ref <git-ref>   clone/fetch the repository and check out <git-ref>
#   --src <dir>       build an existing source tree in place
#
# The local-directory mode is not a convenience: the Rust repository is not
# public yet, so on a host that cannot clone it, the sources arrive by scp.
#
# Ordering is mandatory. `pip install -e python` compiles the C
# extension against rust/target/include/confluent_kafka_bindings.h and links
# libconfluent_kafka from CONFLUENT_KAFKA_LIB_DIR, so cargo must run first.
# This mirrors python/Makefile's `build`.

set -euo pipefail

usage() {
    cat <<'EOF'
Usage:
  build.sh --src <dir>  [--venv <dir>] [--profile release|debug] [--no-venv]
  build.sh --ref <ref>  [--repo <url|path>] [--workdir <dir>] [--venv <dir>]
                        [--profile release|debug]

Options:
  --src <dir>       Build this source tree in place (e.g. an scp'd copy).
  --ref <ref>       Git ref (tag, branch or SHA) to build.
  --repo <url|path> Repository to clone for --ref. Defaults to the origin of
                    the tree this script lives in.
  --workdir <dir>   Where --ref clones to. Default: ./soak-build.
  --venv <dir>      Virtualenv to create/use. Default: <source>/venv-soak.
  --profile <p>     release (default: the library the wheel ships, built by
                    `make -C rust build-cdylib`) or debug.
  --no-venv         Install into the active Python environment.
  --sha <sha>       Commit the sources correspond to. REQUIRED in practice for
                    --src builds of a tree with no .git (an scp'd copy), which
                    is otherwise untraceable.
  --label <text>    Free-form build label recorded alongside the sha.
  -h, --help        This message.

Writes <source>/python/soak/build-manifest.json (git SHA, rustc
version, build time), which soakclient.py logs at startup so a two-week run is
traceable to an exact commit.
EOF
}

SRC_DIR=""
GIT_REF=""
REPO=""
WORKDIR="$(pwd)/soak-build"
VENV_DIR=""
PROFILE="release"
USE_VENV=1
SHA_OVERRIDE=""
BUILD_LABEL=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --src)     SRC_DIR="$2"; shift 2 ;;
        --ref)     GIT_REF="$2"; shift 2 ;;
        --repo)    REPO="$2"; shift 2 ;;
        --workdir) WORKDIR="$2"; shift 2 ;;
        --venv)    VENV_DIR="$2"; shift 2 ;;
        --profile) PROFILE="$2"; shift 2 ;;
        --sha)     SHA_OVERRIDE="$2"; shift 2 ;;
        --label)   BUILD_LABEL="$2"; shift 2 ;;
        --no-venv) USE_VENV=0; shift ;;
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

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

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
    ROOT="$WORKDIR/confluent-kafka-rust"
    if [[ -d "$ROOT/.git" ]]; then
        echo ">>> Fetching $REPO in $ROOT"
        git -C "$ROOT" fetch --all --tags --prune
    else
        echo ">>> Cloning $REPO into $ROOT"
        git clone "$REPO" "$ROOT"
    fi
    echo ">>> Checking out $GIT_REF"
    git -C "$ROOT" checkout --detach "$GIT_REF"
    # Submodules are deliberately NOT initialised: `kafka` is a multi-GB Java
    # source reference and `unity` only backs the C unit tests. Neither is a
    # prerequisite of `cargo build --features ffi` (build.rs generates from the
    # in-repo rust/generator/messages/ specs), which is why rust/Makefile's
    # `build` target does not depend on them either.
else
    ROOT="$(cd "$SRC_DIR" && pwd)"
    if [[ ! -f "$ROOT/rust/Cargo.toml" ]]; then
        echo "ERROR: $ROOT does not look like the client source tree "\
             "(no rust/Cargo.toml)" >&2
        exit 2
    fi
    echo ">>> Building the source tree at $ROOT in place"
fi

SOAK_DIR="$ROOT/python/soak"
if [[ ! -d "$SOAK_DIR" ]]; then
    echo "ERROR: $SOAK_DIR not found — is this source tree too old?" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 2. Build the Rust client with the FFI feature
#
# Produces rust/target/<cargo profile>/libconfluent_kafka.{so,dylib,a} and
# rust/target/include/confluent_kafka_bindings.h (the cbindgen header of `_err`
# twins the C extension includes). A release build is the library the C
# library and the Python wheel ship, `make -C rust build-cdylib` in
# target/release-cdylib/, when the source tree has that target; an older ref
# builds `cargo build --features ffi --release` as it did.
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
if ! ls "$LIB_DIR"/libconfluent_kafka.* >/dev/null 2>&1; then
    echo "ERROR: no libconfluent_kafka.* in $LIB_DIR after the cargo build" >&2
    exit 1
fi
if [[ ! -f "$ROOT/rust/target/include/confluent_kafka_bindings.h" ]]; then
    echo "ERROR: rust/target/include/confluent_kafka_bindings.h missing after the cargo build" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 3. Virtualenv
# ---------------------------------------------------------------------------
PYTHON="${PYTHON:-python3}"
if [[ "$USE_VENV" -eq 1 ]]; then
    [[ -n "$VENV_DIR" ]] || VENV_DIR="$ROOT/venv-soak"
    if [[ ! -d "$VENV_DIR" ]]; then
        echo ">>> Creating virtualenv $VENV_DIR"
        "$PYTHON" -m venv "$VENV_DIR"
    fi
    # shellcheck disable=SC1091
    source "$VENV_DIR/bin/activate"
    PYTHON="$VENV_DIR/bin/python"
    echo ">>> Using virtualenv $VENV_DIR"
else
    VENV_DIR=""
    echo ">>> Installing into the active Python environment"
fi

"$PYTHON" -m pip install --upgrade pip setuptools wheel

# ---------------------------------------------------------------------------
# 4. Soak dependencies, then the bindings themselves
# ---------------------------------------------------------------------------
echo ">>> pip install -r requirements.txt"
"$PYTHON" -m pip install -r "$SOAK_DIR/requirements.txt"

echo ">>> pip install -e python (CONFLUENT_KAFKA_LIB_DIR=$LIB_DIR)"
CONFLUENT_KAFKA_LIB_DIR="$LIB_DIR" \
    "$PYTHON" -m pip install -e "$ROOT/python"

# Fail loudly here rather than three days into a soak. Run from $ROOT (which
# contains no confluent_kafka/) and assert the modules resolved
# inside the tree we just built: `python -` puts the cwd first on sys.path, so
# running this from another checkout's python/ would import that one
# instead and the check would pass while the install was broken.
( cd "$ROOT" && CONFLUENT_KAFKA_LIB_DIR="$LIB_DIR" ROOT="$ROOT" \
    SOAK_DIR="$SOAK_DIR" "$PYTHON" - <<'PYEOF'
import os
import sys

import confluent_kafka.admin
import confluent_kafka.consumer
import confluent_kafka.producer

root = os.path.realpath(os.environ["ROOT"])
for module in (confluent_kafka.producer, confluent_kafka.consumer,
               confluent_kafka.admin):
    path = os.path.realpath(module.__file__)
    if not path.startswith(root + os.sep):
        sys.exit(">>> ERROR: {} resolved to {}, outside the tree just built "
                 "({})".format(module.__name__, path, root))
print(">>> bindings import OK: confluent_kafka=%s admin=%s"
      % (os.path.dirname(confluent_kafka.producer.__file__), confluent_kafka.admin.__file__))

# Import the soak client too: it additionally needs psutil and the
# soak_metrics import, and a missing dependency or a syntax
# error here would otherwise surface as a supervised restart loop on the first
# run.sh invocation instead of as a build failure.
sys.path.insert(0, os.environ["SOAK_DIR"])
import soakclient  # noqa: E402

print(">>> soakclient import OK: %s" % soakclient.__file__)
PYEOF
)

# The unit suite needs no broker and runs in ~0.05 s, so there is no reason for a
# build to hand over an artifact whose payload parsing or duplicate/gap
# accounting is broken.
echo ">>> pytest $SOAK_DIR/test"
"$PYTHON" -m pytest "$SOAK_DIR/test" -q

# ---------------------------------------------------------------------------
# 5. Manifest — logged by soakclient.py at startup
# ---------------------------------------------------------------------------
MANIFEST="$SOAK_DIR/build-manifest.json"
GIT_SHA="$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
GIT_DESCRIBE="$(git -C "$ROOT" describe --tags --always --dirty 2>/dev/null || echo unknown)"
GIT_BRANCH="$(git -C "$ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"

# An scp'd tree has no .git, so `rev-parse` yields "unknown" and the manifest
# cannot identify the commit — defeating its entire purpose in exactly the mode
# the README recommends (the repo is private and cannot be cloned on the box).
# --sha supplies it; without it, say so loudly here AND in the manifest, so the
# soak's startup log repeats the warning for the next two weeks.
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
PYTHON_VERSION="$("$PYTHON" -c 'import sys; print(sys.version.split()[0])')"
BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# Built with json.dump, not string interpolation into a quoted literal:
# BUILD_LABEL is operator-supplied (--label) and a `"` in it would break the
# JSON (and, less obviously, so could one in GIT_BRANCH). Every value is
# passed through the environment rather than shell-quoted into the script
# text, so none of them can inject anything.
MANIFEST_GIT_SHA="$GIT_SHA" \
MANIFEST_GIT_SHA_SOURCE="$SHA_SOURCE" \
MANIFEST_TRACEABLE="$TRACEABLE" \
MANIFEST_BUILD_LABEL="$BUILD_LABEL" \
MANIFEST_GIT_DESCRIBE="$GIT_DESCRIBE" \
MANIFEST_GIT_BRANCH="$GIT_BRANCH" \
MANIFEST_GIT_REF_REQUESTED="${GIT_REF:-<local source>}" \
MANIFEST_SOURCE_ROOT="$ROOT" \
MANIFEST_CARGO_PROFILE="$CARGO_PROFILE" \
MANIFEST_RUSTC_VERSION="$RUSTC_VERSION" \
MANIFEST_CARGO_VERSION="$CARGO_VERSION" \
MANIFEST_PYTHON_VERSION="$PYTHON_VERSION" \
MANIFEST_VENV="${VENV_DIR:-<none>}" \
MANIFEST_LIB_DIR="$LIB_DIR" \
MANIFEST_BUILD_TIME_UTC="$BUILD_TIME" \
MANIFEST_BUILD_HOST="$(hostname)" \
MANIFEST_PATH="$MANIFEST" \
"$PYTHON" - <<'PYEOF'
import json
import os

manifest = {
    "git_sha": os.environ["MANIFEST_GIT_SHA"],
    "git_sha_source": os.environ["MANIFEST_GIT_SHA_SOURCE"],
    "traceable": os.environ["MANIFEST_TRACEABLE"] == "true",
    "build_label": os.environ["MANIFEST_BUILD_LABEL"],
    "git_describe": os.environ["MANIFEST_GIT_DESCRIBE"],
    "git_branch": os.environ["MANIFEST_GIT_BRANCH"],
    "git_ref_requested": os.environ["MANIFEST_GIT_REF_REQUESTED"],
    "source_root": os.environ["MANIFEST_SOURCE_ROOT"],
    "cargo_profile": os.environ["MANIFEST_CARGO_PROFILE"],
    "rustc_version": os.environ["MANIFEST_RUSTC_VERSION"],
    "cargo_version": os.environ["MANIFEST_CARGO_VERSION"],
    "python_version": os.environ["MANIFEST_PYTHON_VERSION"],
    "venv": os.environ["MANIFEST_VENV"],
    "lib_dir": os.environ["MANIFEST_LIB_DIR"],
    "build_time_utc": os.environ["MANIFEST_BUILD_TIME_UTC"],
    "build_host": os.environ["MANIFEST_BUILD_HOST"],
}
with open(os.environ["MANIFEST_PATH"], "w") as fh:
    json.dump(manifest, fh, indent=2)
    fh.write("\n")
PYEOF

echo ">>> Wrote $MANIFEST"
cat "$MANIFEST"

cat <<EOF

>>> Build complete.

    source ${VENV_DIR:-<active env>}/bin/activate
    cd $SOAK_DIR
    TESTID=<id> ./run.sh <client.config>                 # 80 msg/s, 50 B payloads
    HI=true TESTID=<id> ./run.sh <client.config>         # 1000 msg/s, 10 KB payloads

    Rolling is cluster-side: point bootstrap.servers at the rolled cluster.
    Override anything with SOAK_RATE=, SOAK_PAYLOAD_SIZE=, SOAK_VARIANT=.

    Recommended for real batch runs: SOAK_JEMALLOC=true. Under a producer
    stall, glibc can permanently strand freed memory (measured: RSS stayed at
    449 MiB with no recovery); jemalloc returns it on its own (449 -> 109 MiB).
    Needs libjemalloc on this host (Debian/Ubuntu: apt-get install
    libjemalloc2) -- run.sh fails loudly at startup if it is missing rather
    than silently running on glibc. See "Memory allocator" in
    ./run.sh --help for the full explanation and why the default stays off.

    SOAK_JEMALLOC=true TESTID=<id> ./run.sh <client.config>
EOF
