#!/bin/bash
set -ex

echo "=== macOS agent diagnostics (pre-install) ==="
uname -a
sw_vers || true
echo "PATH=$PATH"

# macOS's default per-process open-file soft limit (typically 256) is far
# too low for the integration suite: the Kafka test server holds the log
# segments and the sockets of every live cluster in one process, and each gRPC
# backend and test process holds its own connections. The Linux CI image's
# default is already high enough. 10240 matches macOS's typical
# kern.maxfilesperproc ceiling; fall back to the process's hard limit if
# that is lower on this host.
echo "--- Raising open-file limit for the integration suite ---"
echo "ulimit -n before: $(ulimit -n)"
ulimit -n 10240 2>/dev/null || ulimit -n "$(ulimit -Hn)"
echo "ulimit -n after: $(ulimit -n)"

echo "--- Homebrew / cmake / rustup check (before install) ---"
command -v brew >/dev/null 2>&1 && brew --version || echo "brew not found"
command -v cmake >/dev/null 2>&1 && cmake --version || echo "cmake not found"
command -v rustc >/dev/null 2>&1 && rustc --version || echo "rustc not found"

echo "=== Installing dependencies ==="
# Each download is retried with `retry`, from .semaphore/job-start.sh, which every job sources
# before this script. An installer downloads too, so it is retried as well.
if ! command -v brew >/dev/null 2>&1; then
  retry curl -fsSL -o /tmp/homebrew-install.sh https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh
  retry env NONINTERACTIVE=1 /bin/bash /tmp/homebrew-install.sh
fi
eval "$(/opt/homebrew/bin/brew shellenv)"
export HOMEBREW_NO_ASK=1
retry brew install cmake
# The Kafka test server the integration tests run needs a JDK.
retry brew install openjdk@21
JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
export JAVA_HOME
retry curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o /tmp/rustup-init.sh
retry sh /tmp/rustup-init.sh -y --no-modify-path --default-toolchain none
source "$HOME/.cargo/env"
retry git submodule update --init --depth=1 kafka

# MACOS_INSTALL_GRPC_CPP=true installs the build dependencies of the native C++
# gRPC server (make -C c grpc-native): the grpc++ and protobuf headers and
# libraries, protoc, grpc_cpp_plugin, and pkg-config. Homebrew provides prebuilt
# bottles for this agent's macOS version, so no source build is required. Only
# the job that needs these packages sets this variable.
if [ "${MACOS_INSTALL_GRPC_CPP:-}" = "true" ]; then
  retry brew install grpc
  command -v pkg-config >/dev/null || retry brew install pkgconf
fi

# MACOS_ENSURE_ROSETTA=true installs Rosetta 2 if it is missing. Building the
# native .NET gRPC server (make -C dotnet grpc-native, or grpc-native-aot) runs Grpc.Tools'
# protoc, and Grpc.Tools ships no macOS arm64 protoc, so on this arm64 agent it
# runs the macosx_x64 one under Rosetta 2. The check runs an x86_64 slice of
# /usr/bin/true and skips the install when that already works. Only the jobs that
# need Rosetta set this variable.
if [ "${MACOS_ENSURE_ROSETTA:-}" = "true" ]; then
  if ! /usr/bin/arch -x86_64 /usr/bin/true 2>/dev/null; then
    sudo softwareupdate --install-rosetta --agree-to-license
  fi
fi

export RUST_TEST_THREADS=4

export CONFLUENT_KAFKA_TEST_FUTURE_TIMEOUT=8

echo "=== macOS agent diagnostics (post-install) ==="
brew --version
cmake --version
# From rust/, so rustup resolves the pinned rust/rust-toolchain.toml.
(cd rust && rustc --version && cargo --version)
"$JAVA_HOME/bin/java" -version

set +x
