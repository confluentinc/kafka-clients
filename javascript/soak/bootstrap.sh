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
# One-time EC2 (Ubuntu) bootstrap for the Rust client's JavaScript soak.
#
# Installs the build toolchain, a pinned Node.js and, on a box that has none
# running, the OpenTelemetry Collector and the soak's metrics pipeline, then
# builds the client. Ported from dotnet/soak/bootstrap.sh, with two changes:
#
#   1. A pinned Node.js replaces the .NET SDK: the official tarball, its
#      SHA-256 checked, unpacked per-user into ~/.node (no sudo, no apt
#      repository). It is the Node.js CI builds the npm package's Linux addon
#      with (.semaphore/build-javascript-native.sh, whose pin this one must
#      equal: verifiable_clients/test/soak_bootstrap_sh.test.js checks it).
#   2. A collector that is already running is left alone. The box this soak
#      joins runs the Python and .NET soaks, whose collector carries the live
#      config: restarting it would interrupt their metrics, and copying this
#      directory's otel-config.yaml over it would replace that config. That
#      collector serves this soak as it is (it routes nothing by client).
#
# libjemalloc2 and the Rust toolchain are KEPT. cargo still builds the library
# first, and the glibc strand the jemalloc option addresses is a property of the
# NATIVE allocator, which the Rust core uses under Node.js too (V8's own heap
# is separate) -- it is not a Python artifact.
#
# The repository CANNOT be cloned on the box (the Confluent GitHub org's IP
# allow list blocks it -- auth succeeds, the IP check fails). Ship the source
# with `git archive | ssh ... tar -x`, and run this from the unpacked
# javascript/soak directory. Because such a tree has no .git, the commit SHA
# must be passed explicitly (build.sh --sha records it).
#
# Usage:
#   ./bootstrap.sh <sha> [label]        # first-time setup; build.sh for rebuilds
#
# On a box with no collector running, fill the three FILL_IN_* values in
# otel-config.yaml first.

set -euo pipefail

if [[ $# -lt 1 || "$1" == "-h" || "$1" == "--help" ]]; then
    echo "Usage: $0 <sha> [label]" >&2
    exit 1
fi
SHA="$1"
LABEL="${2:-bootstrap}"

SOAK_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_DIR="$(cd "$SOAK_DIR/../.." && pwd)"   # javascript/soak -> repo root

# The Node.js the soak builds and runs with. These three must equal
# .semaphore/build-javascript-native.sh's (a test checks it).
NODE_VERSION=22.23.4
NODE_SHA256_X64=b8492284c76a54baf58d61668dd0e41ee0fc98adabf9503d30f05d08f55b4406
NODE_SHA256_ARM64=f7a1e486dbc8b286847815b477d4fb5e9fb963ed4489c3e1588853d685f589f9
NODE_HOME="$HOME/.node"

otel_collector_version=0.130.0

case "$(uname -m)" in
    x86_64)  node_arch=x64;   node_sha256=$NODE_SHA256_X64;   deb_arch=amd64 ;;
    aarch64) node_arch=arm64; node_sha256=$NODE_SHA256_ARM64; deb_arch=arm64 ;;
    *) echo "ERROR: no Node.js tarball for $(uname -m)" >&2; exit 1 ;;
esac
otel_collector_package_url="https://github.com/open-telemetry/"\
"opentelemetry-collector-releases/releases/download/"\
"v${otel_collector_version}/otelcol-contrib_${otel_collector_version}_linux_${deb_arch}.deb"

# --- checks, before touching the box -----------------------------------------
collector_running=false
if systemctl is-active --quiet otelcol-contrib 2>/dev/null; then
    collector_running=true
fi

validate_config() {
    local errors=0
    local token
    for token in FILL_IN_REGION_HERE FILL_IN_ROLE_ARN_HERE FILL_IN_REMOTE_WRITE_ENDPOINT_HERE; do
        if grep -q "$token" "$SOAK_DIR/otel-config.yaml"; then
            echo "ERROR: $token is not filled in otel-config.yaml" >&2
            errors=$((errors + 1))
        fi
    done
    if [[ $errors -gt 0 ]]; then
        echo "Configuration validation failed. Fill in otel-config.yaml and re-run." >&2
        exit 1
    fi
    echo "Configuration validation passed."
}
# Only a collector this script installs uses the file.
if ! $collector_running; then
    validate_config
fi

# ~/.node is this script's: it never replaces a directory it did not make.
node_installed="$("$NODE_HOME/bin/node" --version 2>/dev/null || true)"
if [[ "$node_installed" != "v$NODE_VERSION" && -e "$NODE_HOME" ]]; then
    echo "ERROR: $NODE_HOME exists but does not hold Node.js v$NODE_VERSION" \
         "(it holds ${node_installed:-no Node.js}). Move it aside and re-run;" \
         "nothing was changed." >&2
    exit 1
fi

# Runs a command up to 5 times, 5 seconds apart: for a download, which can fail for a moment.
retry() {
    _n=1
    while [ "$_n" -le 5 ]; do
        if "$@"; then return 0; fi
        [ "$_n" -eq 5 ] && break
        echo "retry: attempt $_n/5 of '$*' failed; sleeping 5s" >&2
        _n=$((_n + 1))
        sleep 5
    done
    echo "retry: '$*' failed after 5 attempts" >&2
    return 1
}

downloads="$(mktemp -d)"
node_staging=""
cleanup() {
    rm -rf "$downloads"
    if [[ -n "$node_staging" && -d "$node_staging" ]]; then
        rm -rf "$node_staging"
    fi
}
trap cleanup EXIT

# --- system packages --------------------------------------------------------
# libjemalloc2: SOAK_JEMALLOC=true LD_PRELOADs it to fix the glibc RSS strand a
# producer stall leaves behind; run.sh fails loudly at startup if it is
# requested but missing. python3: node-gyp runs gyp with it. bzip2: run.sh
# compresses the rotated logs with it.
sudo apt-get update
sudo apt-get install -y \
    git curl wget build-essential pkg-config libssl-dev \
    python3 bzip2 libjemalloc2

# --- Rust toolchain (build.sh assumes cargo/rustc are on PATH) --------------
export PATH="$HOME/.cargo/bin:$PATH"
if ! command -v cargo >/dev/null 2>&1; then
    retry curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o "$downloads/rustup-init.sh"
    retry sh "$downloads/rustup-init.sh" -y
fi

# --- Node.js ----------------------------------------------------------------
# The official tarball rather than the distro's package (older than
# package.json's engines) or NodeSource's apt repository (a third-party
# repository on a shared box). It carries include/node/, which the addon build
# compiles against, so node-gyp downloads no headers.
if [[ "$node_installed" == "v$NODE_VERSION" ]]; then
    echo ">>> Node.js $node_installed is already in $NODE_HOME"
else
    node_tarball="node-v$NODE_VERSION-linux-$node_arch.tar.gz"
    retry curl --proto '=https' --tlsv1.2 -sSfL -o "$downloads/$node_tarball" \
        "https://nodejs.org/dist/v$NODE_VERSION/$node_tarball"
    if ! echo "$node_sha256  $downloads/$node_tarball" | sha256sum -c -; then
        echo "ERROR: $node_tarball does not have the pinned SHA-256" >&2
        exit 1
    fi
    # Unpacked beside its destination and moved there whole, so that an
    # interrupted run never leaves a partial ~/.node that the check above takes
    # for an installed one.
    node_staging="$(mktemp -d "$NODE_HOME.XXXXXX")"
    tar -xzf "$downloads/$node_tarball" -C "$node_staging" --strip-components=1
    mv "$node_staging" "$NODE_HOME"
fi
export PATH="$NODE_HOME/bin:$PATH"
echo ">>> Node.js $(node --version), npm $(npm --version)"

# --- OpenTelemetry Collector ------------------------------------------------
if $collector_running; then
    echo ">>> otelcol-contrib is already running: leaving it, and its config, alone"
else
    retry wget -O "$downloads/otelcol-contrib.deb" "$otel_collector_package_url"
    sudo dpkg -i "$downloads/otelcol-contrib.deb"
    sudo cp "$SOAK_DIR/otel-config.yaml" /etc/otelcol-contrib/config.yaml
    sudo systemctl restart otelcol-contrib
fi

# --- build the client -------------------------------------------------------
"$SOAK_DIR/build.sh" --src "$SRC_DIR" --sha "$SHA" --label "$LABEL"

cat <<EOF

All done. Node.js is in \$HOME/.node; add it to your shell profile so run.sh
finds it (or run the soak with SOAK_NODE=\$HOME/.node/bin/node):

  export PATH="\$HOME/.node/bin:\$PATH"

Then:

  cd $SOAK_DIR
  OTEL_METRICS_EXPORTER=otlp OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \\
      TESTID=<id> ./run.sh <client.config>
EOF
