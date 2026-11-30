# Examples

Runnable C programs that use the client against a real Kafka broker, one per
example of [`rust/examples`](../../rust/examples/README.md), with the same
names, arguments and output. Each `.c` file in this directory is one example.
Two groups have their own folder: `schemaregistry/` (Schema Registry
serializers) and `admin/` (one example per `Admin` RPC).

## Start a broker

A single-node Kafka in Docker. On a one-broker cluster the transaction-state
topic's replication factor must be lowered to 1, which the settings below do:

```
docker run -d --name kafka-examples -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_LOG_DIRS=/tmp/kraft-combined-logs \
  apache/kafka:latest
```

Tear down with `docker rm -f kafka-examples`. This also deletes all topic data.

## Build

From the `c/` directory:

```
make examples
```

builds the Rust library with the C API, then every example into
`build/examples/`: `producer`, `consumer`, `admin_create_topics`, ... The
examples link the shared library, `libconfluent_kafka.so`, found through the
build tree's RPATH. The Schema Registry examples are built only when CMake
finds libschemaregistry (see below).

## Run an example

```
./build/examples/<name>
```

Every example connects to `localhost:9092` by default. Set
`KAFKA_BOOTSTRAP_SERVERS` to use another broker:

```
KAFKA_BOOTSTRAP_SERVERS=broker:9092 ./build/examples/<name>
```

The library logs to stderr, filtered by `RUST_LOG` (`RUST_LOG=off` silences
it).

The client examples are:

| Example | What it does |
|---|---|
| `producer` | Sends ten records, waiting for each one's delivery |
| `producer_callback` | Sends ten records with a delivery callback each |
| `consumer` | Subscribes with a rebalance listener and consumes until a poll returns nothing, or Ctrl-C |
| `transactional_producer` | Sends a hundred records in one transaction, handling errors by their KIP-1050 category |

They follow the C API's conventions (`../README.md`): a fallible function
takes a trailing `kafka_common_Error_t **out_err` pointing to `NULL`, every
owned handle is freed with its `_destroy` (a client is closed, and its
`__execute_callbacks` run, first: `_destroy` runs no callback, and it is
called once those calls returned, never from inside a callback or another
call of the same client, which aborts), and an error
is printed with
`kafka_common_Error_to_string`, which renders it as the Rust client's
`Display` does (`TopicExistsError: Topic 'orders' already exists.`).

## Admin examples

`admin/` has one example per `Admin` RPC, built as `admin_<name>`. Each takes
its input on the command line and prints the outcome of each item it asked
for. It exits with code 0 when everything succeeded, 1 when an operation failed
(the failures go to stderr, after the successes are printed), and 2 on a usage
error, which also prints the example's usage line.

```
./build/examples/admin_create_topics orders:3:1 payments
./build/examples/admin_describe_topics orders
```

`-X key=value` sets any admin client property, as librdkafka's tools do; it
also overrides `KAFKA_BOOTSTRAP_SERVERS`:

```
./build/examples/admin_list_topics \
    -X bootstrap.servers=broker:9093 -X security.protocol=SASL_SSL \
    -X sasl.mechanism=PLAIN \
    -X 'sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="u" password="p";'
```

Two examples refuse a value the Rust ones send, because the C API cannot
carry it: `admin_create_topics` a partition count or replication factor below
-1 (the C API reads every negative value as the broker default) and
`admin_alter_client_quotas` a NaN quota value (the C API reads NaN as a
removal). The Rust examples send these. The broker rejects the counts, and
the Rust example prints its error; it rejects a NaN quota only from Kafka 4.4,
and a broker before it, such as the 4.3.1 that `apache/kafka:latest` is
today, stores the NaN, the Rust example exiting with code 0. The C examples
refuse both whatever the broker: they print a refusal of their own, with no
client error class, after every argument has parsed, and exit with code 1;
`admin_create_topics` still creates the other topics.

Run an example with `--help` to see its usage line. The shared argument
parsing and client setup are in `admin/common.{h,c}`.

| Area | Examples |
|---|---|
| Topics | `admin_create_topics`, `admin_list_topics`, `admin_describe_topics`, `admin_delete_topics`, `admin_create_partitions` |
| Records and offsets | `admin_delete_records`, `admin_list_offsets` |
| Cluster and configs | `admin_describe_cluster`, `admin_describe_configs`, `admin_incremental_alter_configs`, `admin_list_config_resources`, `admin_describe_features`, `admin_update_features`, `admin_unregister_controller` |
| Replicas | `admin_describe_log_dirs`, `admin_describe_replica_log_dirs`, `admin_alter_replica_log_dirs`, `admin_alter_partition_reassignments`, `admin_list_partition_reassignments`, `admin_elect_leaders` |
| Groups | `admin_list_groups`, `admin_describe_consumer_groups`, `admin_describe_classic_groups`, `admin_list_consumer_group_offsets`, `admin_alter_consumer_group_offsets`, `admin_delete_consumer_group_offsets`, `admin_delete_consumer_groups`, `admin_remove_members_from_consumer_group` |
| ACLs | `admin_create_acls`, `admin_describe_acls`, `admin_delete_acls` |
| Quotas and SCRAM | `admin_describe_client_quotas`, `admin_alter_client_quotas`, `admin_describe_user_scram_credentials`, `admin_alter_user_scram_credentials` |
| Delegation tokens | `admin_create_delegation_token`, `admin_describe_delegation_token`, `admin_renew_delegation_token`, `admin_expire_delegation_token` |
| Transactions | `admin_list_transactions`, `admin_describe_transactions`, `admin_describe_producers`, `admin_abort_transaction`, `admin_fence_producers`, `admin_force_terminate_transaction` |

The broker started above runs most of them; the ones that need more (an
authorizer, delegation tokens, several brokers or log directories, a running
transactional producer) are listed in
[`rust/examples/README.md`](../../rust/examples/README.md#admin-examples).

`make test-examples-integration-c` runs every admin example against such
clusters in Docker: it builds them, then runs the Rust harness's
`rust/tests/integration/admin_examples_test.rs` with
`ADMIN_EXAMPLES_LANGUAGE=c`, which checks the exit code and output of each, as
it does for the Rust examples. `ADMIN_EXAMPLES_C` names another directory to
take the programs from.

## Schema Registry examples

`schemaregistry/` has one producer and one consumer per schema format, the
same as the Rust ones; each producer registers the schema of its records and
its consumer fetches it back by the id each record carries:

| Format | Producer | Consumer | Topic |
|---|---|---|---|
| Avro | `avro_producer` | `avro_consumer` | `avro-users` |
| Protobuf | `protobuf_producer` | `protobuf_consumer` | `protobuf-users` |
| JSON Schema | `json_schema_producer` | `json_schema_consumer` | `json-users` |

They need a Confluent Schema Registry. The registry's own Kafka client has to
reach the broker above, which advertises `localhost:9092`, so the container
shares the host network:

```
docker run -d --name schema-registry-examples --network host \
  -e SCHEMA_REGISTRY_HOST_NAME=localhost \
  -e SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081 \
  -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://localhost:9092 \
  confluentinc/cp-schema-registry:latest
```

They connect to `http://localhost:8081` by default; set `SCHEMA_REGISTRY_URL`
to use another registry:

```
SCHEMA_REGISTRY_URL=http://registry:8081 ./build/examples/avro_producer
```

They use [libschemaregistry](https://github.com/confluentinc/libschemaregistry),
Confluent's C++ Schema Registry client and serdes, for the registry round
trip. It has no C API, so `schemaregistry/sr_serde.{h,cpp}` is a small C++
shim with an `extern "C"` interface: it wraps libschemaregistry's serializers
and deserializers in the C client's serializer and deserializer interfaces
(`kafka_common_serialization_Serializer_new_async`,
`kafka_common_serialization_Deserializer_new_async`), as the Rust examples
wrap `schema-registry-client` in their `Serializer` and `Deserializer`. The
examples themselves are C. Only the first record of a schema reaches the
registry; libschemaregistry caches the schema and its id after that.

### Get libschemaregistry

```
make schemaregistry-deps
```

builds it, once, under `~/.cache/confluent-kafka-c/schemaregistry`
(`SCHEMAREGISTRY_DEPS_DIR`): it bootstraps [vcpkg](https://vcpkg.io) in
`~/vcpkg` (`VCPKG_ROOT`) when it is not there, installs the dependencies
`schemaregistry/vcpkg.json` lists at the baseline that
`schemaregistry/vcpkg-configuration.json` pins, and builds libschemaregistry at
the commit `LIBSCHEMAREGISTRY_COMMIT` in `../Makefile` names, without Data
Contract rules (`SCHEMAREGISTRY_WITH_RULES=OFF`): the rules need the AWS,
Azure, Google Cloud and HashiCorp Vault SDKs, which take hours to build, and
these examples use none of them. vcpkg needs `git`, `curl`, `zip`, `unzip`,
`tar`, `pkg-config` and a C++17 compiler. The next `make examples` finds it and
builds the Schema Registry examples; `make examples REQUIRE_SCHEMAREGISTRY=ON`
fails instead of skipping them when it is missing, as CI does.
