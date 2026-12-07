# Rust client soak test — JavaScript binding

The box scripts of the JavaScript binding's soak: they build the Rust core and
the binding, set up the host, and keep the soak client running for weeks. The
client itself is `../verifiable_clients/soak/soakclient.js`, the Python soak
ported to this binding. Its flags, configuration, loss accounting, exit codes and
metrics are described in
[`../verifiable_clients/README.md`](../verifiable_clients/README.md#soak).

The scripts are `python/soak/`'s and `dotnet/soak/`'s, ported. Their numbers,
dashboards and supervisor line up with those soaks', and everything that differs
is listed under [What differs](#what-differs).

## Layout

```
javascript/soak/
├─ README.md               this file
├─ ccloud.config.example   client config template (copy to ccloud.config)
├─ otel-config.yaml        OpenTelemetry Collector config, for a box that has none
├─ bootstrap.sh            one-time host setup (toolchain, Node.js, collector), then build.sh
├─ build.sh                make -C rust build-cdylib, npm ci, make -C javascript build, the soak's tests
└─ run.sh                  the supervisor: keeps the client alive, rotates its log
```

Their tests are in `../verifiable_clients/test/`: `soak_run_sh.test.js` and
`soak_bootstrap_sh.test.js`, run by `make -C javascript test-verifiable-clients`.

## Quick start

```bash
# 1. Build the Rust core and the binding, from a git ref:
./build.sh --ref v1.2.3
#    or from a source tree that arrived by `git archive`. A tree with no .git
#    needs --sha to be traceable.
./build.sh --src ~/kafka-clients-js --sha "$SHA" --label js-soak1

# 2. Configure the cluster.
cp ccloud.config.example ccloud.config && $EDITOR ccloud.config

# 3. Run under the supervisor, exporting to the box's collector.
export OTEL_METRICS_EXPORTER=otlp OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317
TESTID=js-soak1 ./run.sh ccloud.config              # 80 msg/s, 50 B payloads
HI=true TESTID=js-soak2 ./run.sh ccloud.config      # 1000 msg/s, 10 KB payloads
```

`./run.sh --help` documents every environment variable.

- **TESTID.** Give the soak a TESTID of its own. The topic is
  `rustsoak-$TESTID-<variant>` in every binding's soak, so reusing another
  soak's TESTID would put two soaks on one topic.
- **Endpoint.** Use `127.0.0.1`, not `localhost`: `localhost` may resolve to
  `::1`, and the collector does not listen there.
- **Service name.** `service.name` defaults to the Python soak's,
  `kafka-client-soak-rust`. If the box's other soaks set `OTEL_SERVICE_NAME`,
  set the same value here.
- **Config.** run.sh starts the client with a copy of `ccloud.config` (plus the
  `HI=true` tuning), kept beside it as `.<TESTID>-<SOAK_VARIANT>.config`,
  readable by you only, and deleted when run.sh exits. Keep `ccloud.config` in a
  directory you can write to, and out of `/tmp`: every restart of the client
  reads the copy, and a box empties `/tmp` of files nobody has read for some
  days.

## The EC2 flow

The soak joins a box that runs the other soaks. For a new box, use
`python/soak/create-ec2.sh`, which is language-agnostic and is not copied here.

```bash
# 1. Ship the source. The box cannot clone the repository: the org's IP
#    allow list blocks it. Unpack into a tree of the soak's own.
SHA=$(git rev-parse HEAD)
git archive "$SHA" | ssh -i ~/.ssh/NJC-KEY.pem ubuntu@<ip> \
    'mkdir -p ~/kafka-clients-js && tar -x -C ~/kafka-clients-js'

# 2. On the box, bootstrap once. On a box with no collector running yet,
#    fill in otel-config.yaml first.
cd ~/kafka-clients-js/javascript/soak
./bootstrap.sh "$SHA" js-soak1
export PATH="$HOME/.node/bin:$PATH"            # or SOAK_NODE=$HOME/.node/bin/node

# 3. Run, one tmux pane per soak.
cp ccloud.config.example ccloud.config && $EDITOR ccloud.config
OTEL_METRICS_EXPORTER=otlp OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
    TESTID=js-soak1 ./run.sh ccloud.config
```

`bootstrap.sh` does four things, then calls `build.sh`:

- **Packages:** installs the build toolchain (Rust, `build-essential`,
  `python3` for node-gyp, `bzip2`, `libjemalloc2`).
- **Node.js:** installs the pinned Node.js into `~/.node`. This is the official
  tarball, with its SHA-256 checked, and the same Node.js CI builds the npm
  package's Linux addon with. A test keeps the two pins equal.
- **Collector:** installs it only if none is running. A running collector,
  which serves the box's other soaks, is left alone together with its config.
  It serves this soak unchanged, because it routes nothing by client.
- **Guard:** refuses to replace a `~/.node` that holds a different Node.js.

Rebuild with `build.sh` alone, and only while no soak runs from that tree. The
build replaces `node_modules/`, `dist/` and the addon, and a restart in the
middle of a build would load a half-built tree. For a new build, unpack a new
tree.

## What differs

From `python/soak/run.sh`: the supervisor's logic is unchanged (restart policy,
crash-loop limit, in-place log rotation and its wait for free space, jemalloc
preload); see `python/soak/README.md`. Only three things differ:

- **The child** is `node soakclient.js`, with the Python soak's flags. Its node
  comes from `SOAK_NODE`, defaulting to `node` on PATH.
- **The pre-flight** loads soakclient.js with that node. If the load fails,
  run.sh starts nothing and exits 2 (`EXIT_FATAL`) with node's own error.
- **The environment:** it exports `VERIFIABLE_CLIENT_LOG_LEVEL=INFO`, because
  the JS logger defaults to WARNING, and `SOAK_BUILD_MANIFEST`, unless they are
  already set.

From `python/soak/build.sh`:

- **No virtualenv.** `npm ci` installs `javascript/`'s devDependencies,
  including the OpenTelemetry SDK the export uses. Then
  `make -C javascript build` builds the addon and `dist/`.
- **Static link.** The addon links the library statically, as the npm package's
  addon does: the `release-cdylib` build of `make -C rust build-cdylib`. Use
  `--link dynamic` and `--profile debug` for other builds.
- **Addon check.** It checks that soakclient.js loads the addon just built, and
  not a platform package's. `NODE_DEBUG=confluent_kafka` reports the path.
- **Tests.** It runs the soak's Jest tests.
- **Manifest.** It writes `build-manifest.json`, which soakclient.js logs at
  startup. The client warns when the manifest is missing or names no commit.

From `dotnet/soak/bootstrap.sh`: the pinned Node.js replaces the .NET SDK, and a
running collector is left alone.

From the Python soak's configuration file: `ccloud.config.example` states the
differences.

- **Format.** The file is read as Java `.properties`, so a backslash must be
  written as `\\`.
- **Key checks.** The soak does not check the keys itself. The client rejects a
  bad value (exit 2), but it accepts a key it does not know.
