<!--
Copyright 2026 Confluent Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Verifiable clients, chaos and soak

The tools here run the JavaScript binding's producer and consumer: the
verifiable producer and consumer for Kafka's system tests, the producer and
consumer workloads of the chaos harness, and a soak. Each runs over
the public API (`@confluentinc/kafka-javascript/producer`,
`@confluentinc/kafka-javascript/consumer`), which the files import by the
package's own name (Node's self-reference), so they run from this checkout
once the package is built (`make -C javascript build`).

| File | What it is | Python counterpart |
|---|---|---|
| `verifiable_producer.js` | `org.apache.kafka.tools.VerifiableProducer` | `python/verifiable_clients/verifiable_producer.py` |
| `verifiable_consumer.js` | `org.apache.kafka.tools.VerifiableConsumer` | `python/verifiable_clients/verifiable_consumer.py` |
| `throughput_throttler.js` | `org.apache.kafka.server.util.ThroughputThrottler` | `python/verifiable_clients/throughput_throttler.py` |
| `_common.js` | argument parser, properties reader, `printJson`, shutdown hook | `python/verifiable_clients/_common.py` |
| `chaos_workload.js` | the chaos harness's `ChaosWorkloadService`, producer and consumer | `python/grpc_chaos.py` |
| `soak/soakclient.js`, `soak/soak_metrics.js` | the soak, its producer and consumer | `python/soak/soakclient.py`, `soak_metrics.py` |
| `test/` | their tests (Jest, `make test-verifiable-clients`) | `python/verifiable_clients/test/`, `python/soak/test/` |

## Verifiable producer

`verifiable_producer.js` takes Java's arguments and prints Java's JSON events
(the same names, fields and field order), so Kafka's ducktape tests run it in
place of the Java tool through `VerifiableClientApp`:

    {
      "VerifiableProducer": {
        "class": "kafkatest.services.verifiable_client.VerifiableClientApp",
        "exec_cmd": "node /opt/kafka-dev/tests/js-clients/javascript/verifiable_clients/verifiable_producer.js",
        "pids": "pgrep -f /opt/kafka-dev/tests/js-clients/javascript/verifiable_clients/verifiable_producer.js",
        "kill_signal": 15
      }
    }

Copy a Linux build of `javascript/` (its `package.json`, `dist/`,
`native/build/Release/` and this directory) under the Kafka checkout's `tests/`,
built as `python/verifiable_clients/README.md` describes for the Python tools;
the nodes need Node.js 22.14 or later.

Where the JavaScript tool differs from Java's:

- `exception` in `producer_send_error` names the client's class by the import
  path that exports it (`class @confluentinc/kafka-javascript/common.KafkaError`),
  or by its bare name for a class the client does not export.
- `avg_throughput` is `0` when the run ends in its first millisecond, where
  Java prints `"Infinity"` (as the Python tool does).
- A negative `--message-create-time` is a `producer_send_error`, not the end
  of the producing thread (as the Rust and Python tools do).
- Command-line errors carry Python's argparse messages, since argparse4j is a
  port of argparse.

## Verifiable consumer

`verifiable_consumer.js` takes Java's arguments and prints Java's JSON events
(`startup_complete`, `partitions_assigned`, `partitions_revoked`,
`records_consumed`, `record_data`, `offsets_committed`, `shutdown_requested`
and `shutdown_complete`, with Java's fields in Java's order), so the ducktape
`VerifiableConsumer` service runs it in place of the Java tool through
`VerifiableClientApp`:

    {
      "VerifiableConsumer": {
        "class": "kafkatest.services.verifiable_client.VerifiableClientApp",
        "exec_cmd": "node /opt/kafka-dev/tests/js-clients/javascript/verifiable_clients/verifiable_consumer.js",
        "pids": "pgrep -f /opt/kafka-dev/tests/js-clients/javascript/verifiable_clients/verifiable_consumer.js",
        "kill_signal": 15
      }
    }

As Java's, it subscribes with itself as the rebalance listener, polls with no
time limit, commits each poll's offsets with `commitSync` unless
`--enable-autocommit` is given, and on SIGTERM or SIGINT prints
`shutdown_requested` and wakes the consumer, which then closes within
`--close-timeout`. A run that ends at `--max-messages` prints
`shutdown_requested` after `shutdown_complete`, as Java's shutdown hook runs
at the JVM's exit.

Where the JavaScript tool differs from Java's:

- The client implements only the KIP-848 `consumer` group protocol, so
  `--group-protocol classic`, Java's default, fails when the consumer is built
  with `UnsupportedOperationError`; the system tests pass
  `--group-protocol consumer`.
- `shutdown_complete` comes at least 3 seconds after `startup_complete` (as
  the Rust and Python tools do): a consumer fenced on its first heartbeat
  closes too fast for the ducktape service to see it started. The consumer is
  closed before the wait.
- An error closing the consumer is logged and `shutdown_complete` still
  printed, where it ends Java's `run()` without one (as the Rust and Python
  tools do).
- Command-line errors carry Python's argparse messages, as the producer's do.

`VERIFIABLE_CLIENT_LOG_LEVEL` (`DEBUG`, `INFO`, `WARNING`, the default, or
`ERROR`) sets the tools' own log level on stderr; the core logs to stderr
under `RUST_LOG`.

## Chaos

`chaos_workload.js` is the `ChaosWorkloadService` of
`rust/multilanguage-test-server/proto/chaos_service.proto` for the JavaScript
gRPC server (`javascript/grpc-server/`, image
`confluent-kafka-rust/javascript-grpc-server`, which copies the module in).
Its producer loop is the asyncio Python server's, step for step: it sends on
the harness's schedule, awaiting each `send()` to its hand-over only, and
reports every record from its delivery callback. Its consumer loop is the
asyncio Python server's too: it subscribes with a listener that reports each
callback and commits, then reads the commit back, in `onPartitionsRevoked`;
it reports every record it polls as `Consumed`, or `Corrupted` when it is not
what a producer wrote, and commits after each non-empty poll, synchronously
or with `commitAsync`, as the harness asks. The harness runs them as

    cargo xtask chaos --workload producer:javascript --workload consumer:rust --cycles 3
    cargo xtask chaos --workload producer:rust --workload consumer:javascript --cycles 3

(`Backend::Js` in `rust/tests/chaos/workload.rs`, over `BackendKind::Js`).
`make chaos-javascript` and `make chaos-javascript-native`, from the
repository root, run each pairing under two schedules, leader movement and an
unclean broker roll. The server registers the service with

    const { ChaosWorkloadService } = require('../verifiable_clients/chaos_workload');
    const chaos = new ChaosWorkloadService({ errorToProto: kafkaErrorToProto });
    server.addService(pkg.ChaosWorkloadService.service, chaos.handlers());

and calls `await chaos.stopAll()` at shutdown, before it closes its clients.

## Soak

`soak/soakclient.js` is the Python soak, run the same way and with the same
flags, configuration file and JSONL metrics schema (prefix
`kafka.client.soak.rust_javascript.`):

    node soak/soakclient.js -i soak1 -t my-soak-topic -r 80 -f ccloud.config \
        --variant 848-normal --payload-size 50

Its producer and its consumer run side by side on the same topic. The
configuration file routes a `producer.`, `consumer.` or `admin.` key to that
client, prefix stripped, and an unprefixed key that only the producer or the
consumer takes to that client alone, as the Python soak routes them (the
admin client takes every unprefixed key); the consumer's `group.protocol` is
`consumer` unless the file names one (the Python soak takes it from its
configuration file alone).

Before the run, once the producer and the consumer are built (so a key they
reject leaves no topic behind), it creates its topic through the admin
client unless the topic exists, as the Python soak does, with
`--partitions` (2 by default) and `--replication-factor` (-1 by default, the
broker's). A topic that exists is good, and a restart never deletes it. An
authentication or authorization failure exits 2, since a restart cannot fix
it; any other failure (an unreachable broker, a timeout) exits 3, which the
supervisor retries:

    soakclient: fatal startup error: authentication/authorization failed creating topic 'my-soak-topic': ...
    soakclient: transient startup error: could not create or verify topic 'my-soak-topic': ... If the cluster is reachable this may clear on retry.

As the Python soak's, the
consumer judges loss: each record's offset against its partition's high-water
mark counts duplicates (reported) and missed records (a failure), and each
record's `SoakRecord` payload gives its end-to-end latency
(`consumer.e2e_latency`, per partition, in the latency buckets). It registers
no rebalance listener, as the Python soak does not, and counts a rebalance
when `assignment()` changes; it commits every `--commit-interval` seconds,
classifies its errors (coordinator moves, disconnects), and gives up after
`--max-poll-failures` consecutive failed polls (fewer when they are not
retriable). The producer also judges what a producer alone can: every record's
delivery callback runs exactly once (a missing or a second report fails the
run), and `close()` succeeds. A partition's delivered offsets that go
backwards are counted (`producer.offset_regression`) but do not fail it, since
a retry without idempotence may reorder batches. Its exit codes are the
Python soak's (0 PASS, 1 a missed record or a delivery-report failure, 2 a
configuration a client rejects or an authentication or authorization failure,
3 a topic that could not be created or verified, 4 a consumer that gave up or
a shutdown that wedged past `--shutdown-timeout`), so the Python soak's
supervisor and its restart policy apply to it: on the box, `../soak/run.sh`
(`python/soak/run.sh`, ported; see [`../soak/README.md`](../soak/README.md))
keeps it running.

At startup it logs the build manifest `../soak/build.sh` writes
(`SOAK_BUILD_MANIFEST`, else `../soak/build-manifest.json`), as the Python
soak does, so a run is traceable to a commit, and warns when there is none or
it names no commit:

    build manifest: {"addon":"...","build_label":"js-soak1","git_sha":"...",...}
    no build manifest at <path> (<reason>); this build is not traceable to a commit

The JSONL file is written always. As the Python soak's, the counters and
gauges are also exported over OTLP when `OTEL_METRICS_EXPORTER` asks for it
(`otlp`, `console`, `none`, or a comma-separated list):

    OTEL_METRICS_EXPORTER=otlp OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
    OTEL_SERVICE_NAME=njc-rust-soak-tests \
        node soak/soakclient.js -i soak1 -t my-soak-topic -f ccloud.config

The instrument names, attributes (`host`, `testid`, `variant`), scope
(`confluent.kafka.soak.rust`) and resource are the Python soak's, so the
series reach Prometheus as `kafka_client_soak_rust_javascript_*` and its
dashboards and alerts read them; `producer.latency` and `consumer.e2e_latency`
are exported in seconds, as there, and kept in milliseconds in the file. The
protocol is gRPC unless `OTEL_EXPORTER_OTLP_METRICS_PROTOCOL` or
`OTEL_EXPORTER_OTLP_PROTOCOL` names `http/protobuf` or `http/json`; the
exporter reads the rest of `OTEL_EXPORTER_OTLP_*` itself, and
`OTEL_METRIC_EXPORT_INTERVAL` (60000 ms by default), `OTEL_SERVICE_NAME` and
`OTEL_RESOURCE_ATTRIBUTES` apply. `service.name` defaults to
`kafka-client-soak-rust`, and each process is a new `service.instance.id`, so
a restart starts new series. The OpenTelemetry packages are the client's
development dependencies, loaded only when an export is asked for. The log
states the outcome, the first line at `VERIFIABLE_CLIENT_LOG_LEVEL=INFO`:

    telemetry: OTLP pipeline installed (exporters=otlp, interval=60000ms, endpoint=..., scope=confluent.kafka.soak.rust)
    telemetry: OTEL_METRICS_EXPORTER is unset or 'none'; metrics go to the JSONL file only
    telemetry: DISABLED — could not build the otlp exporter pipeline: <reason>. Metrics go to the JSONL file only.

A failed export is logged as a `telemetry:` warning. The final export at
shutdown waits at most 5 s; a request to a collector that does not answer
still holds the exit until the exporter's own timeout
(`OTEL_EXPORTER_OTLP_TIMEOUT`, 10 s by default), and the run keeps its exit
code if `--shutdown-timeout` expires meanwhile.

Not ported from the Python soak: `--recreate-topic` (which deletes the topic
first), the SASL configuration check before the topic is created (python's
`check_admin_credentials`: SASL keys under a `security.protocol` that is not
SASL, or a `sasl.jaas.config` without a username and password; a wrong
credential still exits 2, from the topic creation), and the EC2 provisioning
script (`create-ec2.sh`, which is language-agnostic). The box's scripts,
`run.sh`, `build.sh` and `bootstrap.sh`, are in [`../soak/`](../soak/README.md).

## Tests

    make -C javascript test-verifiable-clients

builds the package and runs `test/*.test.js`. They need no broker: the
producer logic runs over a stand-in for Java's `MockProducer`
(`test/_mock_producer.js`), whose pending completions the tests reach into,
which the client's `MockProducer` does not expose; the consumer logic runs
over a stand-in for Java's `MockConsumer` (`test/_mock_consumer.js`), whose
`schedulePollTask` the client's `MockConsumer` does not have; the soak's
topic creation runs over the client's `MockAdminClient`, and over a stand-in
for the failures that one does not give (an authorization failure); and the
scripts run end to end against an unreachable broker, the soak exporting to
OTLP collectors the tests run (HTTP/JSON, gRPC, and one that never answers)
with its topic created on a `MockAdminClient` (`test/_preload_mock_admin.js`,
preloaded with `node --require`). The box's scripts run over stand-ins:
`../soak/run.sh` over a stand-in node, and once over the soak client itself
(`test/soak_run_sh.test.js`), and `../soak/bootstrap.sh` over stand-ins for
every command that would change the machine (`test/soak_bootstrap_sh.test.js`).
