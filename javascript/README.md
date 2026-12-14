# Confluent Kafka JavaScript (Node.js) client — preview

A Node.js client for Apache Kafka built on the C FFI of the Confluent Kafka
Rust client, in the same way as the Python client in `../python`. It is a
Node-API addon written in plain C (`native/`), targeting Node-API version 9,
so one build works on every Node release that supports it; the package itself
needs Node.js 22.14 or later (`engines`). The addon sits under a thin layer
written in TypeScript (`src/`), compiled into CommonJS with its type
declarations (`dist/`), so it is used from CommonJS (`require`), from ES
modules (`import`) and from TypeScript alike (see "Layout" for the import
forms).

Moving from 1.x (either of its APIs) or from KafkaJS: see
[`MIGRATION.md`](MIGRATION.md), the migration guide to 4.x, which lists what
replaces what, what is not offered and what changes silently (first of all,
`await send()` now means accepted, not delivered, and the default partitioner
hashes keys with CRC-32).

The API follows the Java client's shape (`KafkaProducer`, `ProducerRecord`,
`RecordMetadata`, `Admin`, `KafkaFuture`), with JavaScript idioms (a `Promise`
for a blocking call, a `KafkaFuture` whose `get()` returns a `Promise`). The
preview covers the producer, its transactions included ("Transactions",
below), the consumer (`KafkaConsumer`, `ConsumerRecord`,
`SubscriptionPattern`; "The consumer", below) and the admin client ("The admin
client", below).

The package is `@confluentinc/kafka-javascript`, the npm name of the
librdkafka-based client, at version `4.4.0-beta.1`: like the Rust-based Python
client, which reuses PyPI's `confluent-kafka` at `4.4.0b1`, it is told apart
from the earlier client (0.x and 1.x releases) by version, 4.0.0 or higher.
Its pre-releases are published under npm's `beta` dist-tag, never `latest`,
`rc` or `alpha`, which the earlier client's 1.x releases hold. The npm 1.x
releases are built from the `2.x` branch of
[confluent-kafka-javascript](https://github.com/confluentinc/confluent-kafka-javascript);
report a 1.x bug against that branch (the issue form asks which version). While it is in
preview, the first client a process builds emits one `ExperimentalWarning`;
`node --no-warnings` silences it. The binding's debug lines (the producer's
creation, close and callback pump, the addon it loads) are shown with
`NODE_DEBUG=confluent_kafka`; the core logs on its own under `RUST_LOG`. The
repository's `package.json` stays `private`; the release pipeline writes the
published one (see "Packaging").

## Install from npm

```bash
npm install @confluentinc/kafka-javascript@beta
```

Prebuilt for Linux x64 with glibc 2.28 or newer (RHEL 8, Debian 10, Ubuntu
20.04 and later) and for macOS 11 or newer on Apple silicon, on Node.js 22.14
or newer (tested on 22, 24 and 26). The main package carries the compiled
library only; npm installs the one platform package of the machine,
`@confluentinc/kafka-javascript-linux-x64-gnu` or `-darwin-arm64`, which the
main package pins at its own version in its optional dependencies. Each
carries the addon with the Rust client linked in, so nothing is built at
install time, nothing is downloaded, and `--ignore-scripts` changes nothing; do
not install with `--omit=optional`. Installing for another machine (a
container image built on a laptop) needs npm's `--os`, `--cpu` and `--libc` of
that machine, and so does a lockfile made on one OS and installed on another:
without them it has no entry for the other machine's platform package. A
missing platform package fails at load with an error that names the package
and these causes. Linux arm64, musl (Alpine) and Windows have no platform package
in the preview: build from source there.

## Requirements

- Node.js 22.14 or newer, with its headers (official tarballs, Homebrew and Nix
  installs ship them under `<prefix>/include/node`).
- A C compiler and Python 3 (for node-gyp). node-gyp itself is the copy npm
  bundles.
- The devDependencies, from `package-lock.json` (TypeScript and `@types/node`
  compile the library; the gRPC packages serve the multilanguage suite below):

  ```bash
  (cd javascript && npm ci)
  ```
- The Rust library and its bindings header:

  ```bash
  make -C rust build-all-features   # rust/target/release/libconfluent_kafka.*
                                    # rust/target/include/confluent_kafka_bindings.h
  ```

## Build and test

```bash
(cd javascript && npm ci)            # once: typescript, @types/node and the gRPC packages
make -C javascript build             # the addon (node-gyp) and the library (tsc, src/ -> dist/);
                                     # or, from the repository root: make build-javascript
make -C javascript test-static       # header conformance and package layout, no build needed
make -C javascript test-unit         # no broker needed (Jest; JEST_ARGS='-t <name>' picks tests)
make -C javascript test-typing       # dist/'s declarations type-check under --strict
make -C javascript format-check      # Prettier (make -C javascript format rewrites)
make -C javascript check-api         # the interface check: dist/'s declarations and the exports
                                     # map against the API report in api/ (update-api records it)
make -C javascript test-integration  # starts a scratch broker with docker, or uses
                                     # KAFKA_BOOTSTRAP_SERVERS when it is set
```

The tests run on Jest (`jest.config.cjs`, a project per target), each file
in a Node.js process of its own. `make test` runs them all, then, on Linux, the container arm of the Rust
multilanguage suite (below; it is skipped with a message elsewhere). Every
target that runs tests but `test-static` builds first: the tests, the example
and the gRPC server are JavaScript run against the compiled `dist/`.
`make build-addon` and `make build-ts` build either half. `TSC` (default
`node_modules/.bin/tsc`) points at another TypeScript compiler, and
`TS_TYPE_ROOTS` (default `node_modules/@types`) at the `@types/node` the typing
tests use; without a runnable `tsc` the build fails, telling you to run
`npm ci`.

`CONFLUENT_KAFKA_LIB_DIR` (default `../rust/target/release`) and
`CONFLUENT_KAFKA_INCLUDE_DIR` (default `../rust/target/include`) select the
library and header.

`CONFLUENT_KAFKA_LINK` (`native/binding.gyp`) chooses how the addon links the library:

- `dynamic`, the default, for development, the tests and the gRPC image: it
  links `libconfluent_kafka.{so,dylib}` with an rpath to that directory.
- `static`, for a release: it links `libconfluent_kafka.a` into the addon,
  keeps only the code the addon reaches and exports only the two Node-API
  entry points, so the addon is a single file that needs only the system's
  libraries: `make -C javascript build CONFLUENT_KAFKA_LINK=static`.

## Packaging

The release is three npm packages: the main package (`dist/`, this README,
the changelog, the LICENSE and the NOTICE, which carries Apache Kafka's credit
line) and one platform package per platform, built from its folder of `npm/`,
each holding the statically linked addon, the LICENSE, the NOTICE and
`THIRD_PARTY_LICENSES.txt`, the licences of the Rust crates linked into the
addon, which `.semaphore/third-party-licenses.sh` builds with cargo-about
(`npm/about.toml`). The main package's `package.json` is the repository's
without `private`, `devDependencies` and `scripts`, with the two platform
packages as `optionalDependencies` at its exact version.

```bash
make -C javascript pack        # this machine's static addon, packed into build/pack/ with the
                               # main package (.semaphore/pack-npm.sh --dev), and checked; it
                               # builds the third-party licence file, installing cargo-about
                               # into rust/target/ when it is not on PATH
make -C javascript pack-check  # then installed into a fresh project from the tarballs,
                               # where the smoke program runs (.semaphore/test-npm.sh)
```

`make package-check-javascript`, from the repository root, builds the Rust
library first; the macOS CI job runs it on every build. The release packages
are built, tested and recorded by the tag build of `javascript/v<version>`
(the "Release (JavaScript):" blocks of `.semaphore/release.yml`), and
published from Semaphore by that pipeline's "Publish to npm" promotion
(`.semaphore/publish-npm.yml`), with a granular npm token and no provenance:
a pre-release under the `beta` dist-tag only, which a check refuses to put
on `latest`. `tools/package-smoke/` is the smoke program the install tests
run; it is not published. `cargo xtask bump-version --javascript-version <v>`
(`make bump-version JAVASCRIPT_VERSION=<v>`) sets the version of
`package.json`, its lockfile and every platform package of `npm/` together; its
`MAJOR.MINOR` is the Apache Kafka release in `kafka/`, and its `PATCH` is
`AK_patch × 100 + core_patch × 10 + binding_patch` (`rfc/versioning.md`).

### The Rust multilanguage suite

The Rust integration tests' `multilanguage_test!` producer cases,
`multilanguage_consumer_test!` consumer cases and `multilanguage_admin_test!`
admin cases also run against this client, as their `__grpc_js` arm, through
`grpc-server/grpc_server.js` (a gRPC server on port 50054 over
`rust/multilanguage-test-server/proto`'s `ProducerService`, `ConsumerService`
and `AdminService`, and the chaos harness's `ChaosWorkloadService`; it is not
part of the published package):

```bash
make test-integration-javascript-native  # from the repository root: the server as a host process
make test-integration-javascript         # Linux only: the server in a container (Dockerfile.grpc)
```

The native arm loads `@grpc/grpc-js` and `@grpc/proto-loader`, two of the
devDependencies, from `javascript/node_modules` (`npm ci`);
`make -C javascript grpc-native` checks they are there. Every case runs on
this arm, the producer's transaction cases included.

## Layout

Each Java package has one import path, and each imports from its own path
only: no index re-exports another package. The package root holds only Java's
built-in errors (`IllegalStateError`, `ExecutionError`, ...) and the
`Duration` type:

```js
const { ExecutionError, IllegalArgumentError } = require('@confluentinc/kafka-javascript');
const { KafkaProducer, ProducerRecord, RecordMetadata } = require('@confluentinc/kafka-javascript/producer');
const { KafkaError, KafkaFuture } = require('@confluentinc/kafka-javascript/common');
const { SaslAuthenticationError } = require('@confluentinc/kafka-javascript/common/errors');
const { SslConfigs, SaslConfigs } = require('@confluentinc/kafka-javascript/common/config');
```

The supported import forms are `require` (above), named imports and a
namespace import, from an ES module or from TypeScript, and an ES module's
default import under Node's own loader (`.mjs`, `.mts`, `"type": "module"`):

```js
import { ExecutionError } from '@confluentinc/kafka-javascript';
import { KafkaProducer } from '@confluentinc/kafka-javascript/producer';
import * as errors from '@confluentinc/kafka-javascript/common/errors';
```

A deep import (`@confluentinc/kafka-javascript/dist/producer/kafka_producer`,
`.../producer/kafka_producer`) fails with Node's `ERR_PACKAGE_PATH_NOT_EXPORTED`:
import each package from its path. For a TypeScript setup or a tool that does
not read `exports`, the published package also has the folders behind the
import paths (`producer/`, `common/config/`, ...), each with a `package.json`
pointing into `dist/`.

A default import compiled to CommonJS by an interop helper (TypeScript's
`esModuleInterop`, Babel, a bundler's interop) does not work: the compiled
package sets `__esModule`, so the helper reads a `default` export it does not
have. TypeScript rejects such an import (TS1192, "has no default export");
import by name or as a namespace instead.

A TypeScript project needs `@types/node` (`npm install --save-dev
@types/node`): the declarations type keys and values with Node's `Buffer`, and
the package does not depend on `@types/node` itself, so without it (and without
`skipLibCheck`) tsc reports TS2688 / TS2580 in `producer_record.d.ts`.

```
src/index.ts           the Java built-in errors (IllegalStateError, IllegalArgumentError, ...)
                       and the Duration type
src/producer/          KafkaProducer, ProducerRecord, RecordMetadata, Callback (a type),
                       ProducerConfig, BufferExhaustedError
src/admin/             Admin, KafkaAdminClient, MockAdminClient, the *Options and *Result
                       classes and the admin value classes
src/common/            KafkaError, KafkaFuture, Node, TopicPartition, Uuid, ...; errors/
                       (Java's common.errors), config/ (SslConfigs, SaslConfigs,
                       ConfigResource, TopicConfig, ConfigError, ...), acl/, quota/,
                       resource/, security/auth/ (SecurityProtocol, KafkaPrincipal),
                       security/token/delegation/, ...
src/consumer/          KafkaConsumer, MockConsumer, ConsumerRecord, ConsumerRecords,
                       ConsumerRebalanceListener and OffsetCommitCallback (types),
                       SubscriptionPattern, CloseOptions, ConsumerConfig, the consumer's errors
src/internal/          private helpers (not exported, not declared)
dist/                  src/ compiled by tsc (tsconfig.json): .js, .d.ts and maps, the
                       package's entry points (git-ignored)
native/                the addon: util.h, addon.c, callback_queue.c, error.c, record.c, producer.c,
                       consumer.c, ..., admin.h, admin.c, admin_values.c, and binding.gyp
                       (node-gyp runs here, never at install)
examples/              producer.js, consumer.js and admin/, one example per admin call
                       (examples/README.md)
test/static|unit|typing|integration
npm/                   one folder per platform package (its package.json and README)
```

The addon builds as `native/build/Release/confluent-kafka-javascript.node`,
beside `dist/`. `src/internal/native_loader.ts` loads the platform package's addon
first and falls back to that development build; installing the package runs no build
(`"gypfile": false`, no install scripts).

## Example

```js
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

const producer = new KafkaProducer({
  configs: { 'bootstrap.servers': 'localhost:9092' },
  keySerializer: new StringSerializer(), // string keys and values; without serializers they are bytes
  valueSerializer: new StringSerializer(),
});
const future = await producer.send({                   // resolves at hand-over
  record: new ProducerRecord({ topic: 'demo', key: 'k1', value: 'hello' }),
  // Optional, Java's Callback.onCompletion(metadata, exception): runs before the future completes.
  callback: ({ metadata, exception }) => { /* ... */ },
});
const metadata = await future.get();                   // resolves at delivery
console.log(metadata.topic, metadata.partition, metadata.offset, metadata.timestamp);
await producer.flush();
await producer.close();          // or close(5000) / close({ timeout: 5000 }), milliseconds or a Temporal.Duration
```

`await using producer = new KafkaProducer(...)` closes the producer when its
scope ends (`[Symbol.asyncDispose]` calls `close()`), where the runtime
supports `await using` (Node 24 and later). When the block throws and
`close()` throws too, JavaScript raises a `SuppressedError`, whose `error` is
`close()`'s error and whose `suppressed` is the block's.

### The callback

The callback is Java's `Callback.onCompletion(metadata, exception)` as a
function of one object, named as Java names its parameters:
`({ metadata, exception }) => ...`. `exception` is `null` on success, else the
delivery error, and `metadata` then has Java's `-1` fields. It runs on the JS
thread, before the record's future completes. A callback that returns a
Promise is awaited: the record's future completes, and a `flush()` or
`close()` that covers the record returns, only once that Promise settled, as
Java's wait for the callback to return. A rejection is handled as a throw:
the client logs it, and it reaches no caller, except the callback a
serializer's `ApiError` runs inside `send()`, whose throw or rejection
rejects `send()`, as Java's `onCompletion` throws out of `send()` there. Do not wait inside the
callback's Promise for the future of its own record, or of a record sent
later: it waits for the callback (below).

Callbacks run one at a time, in the order their records complete, as Java
runs them one after another on its I/O thread: a later record's callback
starts only once an earlier callback's Promise has settled, so a slow
callback holds back the callbacks after it, and with them their records'
futures. A callback's timed `future.get({ timeout })` on a later record's
future rejects with `TimeoutError`: that record's callback waits for this
one. Any result but `undefined` is awaited, as `Promise.resolve(result)`:
an expression-bodied arrow such as `() => sent.push(id)`, which returns a
number, is awaited too, so the callback that runs next may have waited for
its turn behind it. A callback that need not be awaited returns nothing:
`({ exception }) => { ... }`.

Inside one of a `KafkaProducer`'s own callbacks, before or after its first
`await`, and in a callback that waited for its turn behind an earlier
callback's Promise, the client answers `flush()` and `close()` of that
producer itself, as Java's do on its I/O thread:

- `flush()` rejects with Java's `KafkaError`, "KafkaProducer.flush()
  invocation inside a callback is not permitted because it may lead to
  deadlock.".
- `close()`, and `close({ timeout })` with a timeout that isn't negative,
  close as `close({ timeout: 0 })`, failing the records still pending with
  "Producer is closed forcefully.", and resolve at once, before the
  producer has finished closing. After the callback's first `await`, or in
  a callback that waited for its turn, the producer finishes closing, and
  closes its serializers, once the callback has returned or its Promise has
  settled; in the callback's synchronous part it does so as soon as the
  close ends. With no timeout or a positive one,
  Java's warning ("Overriding close timeout … ms to 0 ms …") goes first to
  `process.emitWarning`. A negative timeout still rejects with "The timeout
  cannot be negative.".
- The five transaction calls reject with a `KafkaError` naming the call, where
  four of Java's wait on its I/O thread ("Transactions", below).

The client sees the callback through a mark, kept with Node's
`AsyncLocalStorage`, that every `await` in the callback carries, and that
ends once the callback has returned, thrown or settled. A timer or Promise
the callback starts carries it too, until then: its `flush()` is refused
while the callback is pending, and not after. Another producer's `flush()` and
`close()`, and a `MockProducer`'s, are not refused, a client built inside the
callback included, except in another producer's own callback that runs
inside this one, from that producer's `send()` running its queued callbacks:
that callback carries both producers' marks, so both producers' `flush()`
are refused there. The transaction calls are refused the same way. The mark costs
throughput only with a callback, which measured on every record at 2.6% on
Node 22, 6.5% with Node 24's way of carrying `AsyncLocalStorage`, and 8.3%
for an `async` callback. On Node 22, once a process has run a marked
callback, each `await` it runs costs about 50 ns more, and each Promise it
makes about 16 to 25 ns, in a measurement outside the client.

Awaiting the future of the callback's own record or of a record sent later
still waits for the callback itself and can hang, as Java's untimed `get()`
on its I/O thread does: each completes only once its callback ran, while a
timed `get({ timeout })` rejects with `TimeoutError`. A callback Promise that
never settles has no time limit, as in Java: it holds its record's future,
the callbacks of the records after it, `flush()` and `close()`,
`close({ timeout })` included, and a `commitTransaction()` or
`abortTransaction()` that covers it (Transactions, below).

A send callback, and a `whenComplete` action or `thenApply` function on a
future, mostly runs later, from the code that completes the record or the
future: from the event loop or inside a later `send()`. It then has that
code's async context, not the caller's, so an `AsyncLocalStorage` store, such
as the request id a logger reads, is not that of the `send()` that made the
record. Code the call itself runs keeps the caller's store, such as a function
registered on a future that is already done, or a `MockProducer` callback
that `send()` with `autoComplete` or `completeNext()` runs. Code after
`await future.get()` keeps its store, as `await` does. Bind with `AsyncResource.bind` the work that needs
the caller's context, at `send()`, and call it from the callback:

<!-- snippet: fragment -->
```js
const { AsyncResource } = require('node:async_hooks');
// Bound here, in the request's context; called from the callback.
const logDelivery = AsyncResource.bind((exception) => console.log(exception ?? 'delivered'));
await producer.send({ record, callback: ({ exception }) => logDelivery(exception) });
```

Don't bind the callback as a whole: it would then run outside the producer's
own context, so only a callback the core runs in its drain has, before its
first `await`, its `flush()` refused and its `close()` made
`close({ timeout: 0 })`; after that `await`, `flush()` and `close()` there
wait for the callback itself.

### Parameters by name

Every method and constructor takes its parameters as one object, named as
Java names them, and the names given must be one of Java's overloads:
`new KafkaProducer({ configs })` (Java's `Map` and `Properties` constructors;
`configs` is a plain object, and a `Map` throws `TypeError`),
`send({ record })` (Java's `send(record)`, which passes a `null` callback) /
`send({ record, callback })`, `close()` (Java's, which waits as
`close(Duration.ofMillis(Long.MAX_VALUE))` does) / `close({ timeout })`, and `ProducerRecord`'s six constructors, from
`{ topic, value }`, `{ topic, key, value }` and `{ topic, partition, key, value }`
to `{ topic, partition, timestamp, key, value, headers }`. So a record with
headers or a timestamp names its partition, `null` to let the producer choose.
Anything else throws (or rejects with) an `IllegalArgumentError` listing the
overloads:

```
ProducerRecord() takes one of (topic, partition, timestamp, key, value, headers), ..., (topic, value); got (topic, value, headers)
```

An overload with one parameter also takes the value on its own:
`send(record)`, `close(5000)`, `SecurityProtocol.forName('ssl')`, and
`new KafkaProducer({ 'bootstrap.servers': ... })`, the configs themselves. A
plain object is read as `{ configs }` only when it has a `configs` key, so a
config key next to `configs` is refused as an overload no Java constructor has.
A bare value picks its overload by its type, and one that fits none throws
(or rejects with) an `IllegalArgumentError` in the same form:
`send() takes one of (record), (record, callback); got a number`. A method
that only reads (`isDone()`, `name()`, `key()`, `toArray()`) throws
`TypeError` when it is given any argument.

Java's `send(record, callback)` is `send({ record, callback })`: a second
argument is refused with an `IllegalArgumentError`, never dropped.

`null` is Java's `null`. To leave a parameter out, leave its key out, or the
argument: a key set to `undefined`, a bare `undefined` (`forName(undefined)`,
`close(undefined)`, `flush(undefined)`) and `undefined` inside the headers
throw `TypeError` (`"value must not be undefined. Pass null for Java's null,
which sends a tombstone."`), except a config value, which is dropped. A
`timeout` is a `Duration` (exported from the package root): a number of
milliseconds or a `Temporal.Duration` (built into Node 26, from a polyfill
such as `@js-temporal/polyfill` before), rounded down to whole milliseconds.
`Infinity` means no limit; `NaN`, `-Infinity`, a number above
`Number.MAX_SAFE_INTEGER` and a `Temporal.Duration` with years, months or
weeks throw `RangeError`, a negative one Java's `IllegalArgumentError` (from
the client's core, which closes nothing then), and `null` `TypeError('timeout
must not be null')`. A `close()` on a producer already closing or closed is a
close of its own, in the client, and checks its timeout the same way. The
methods returning a Promise (`send`, `flush`, `close`) never throw: every
failure rejects their Promise.

### Serializers

A producer runs its serializers in JavaScript, inside `send()`. A serializer
is an object `{ serialize({ topic, headers, data }), close?() }` (Java's two
`serialize` methods as one), given as a constructor argument, or made by a
synchronous function `({ configs, isKey }) => serializer` in
`key.serializer` / `value.serializer`, which the producer calls once with the
whole configuration, in place of Java's class and its `configure()`. The
function gets the configuration with the `client.id` the core generated, once
the core has checked the configuration, as Java configures a serializer. The
keys a serde config function reads reach the core, which lists the ones it
doesn't use, such as `schema.registry.url` *(deviation: Java marks them used,
so Java doesn't list them)*. A constructor argument wins, and its config key
is then ignored. Java's built-in serializers are classes, built with `new`:
`StringSerializer`, `ByteArraySerializer`, `ShortSerializer`,
`IntegerSerializer`, `LongSerializer`, `FloatSerializer`, `DoubleSerializer`,
`BooleanSerializer`, `UUIDSerializer` and `VoidSerializer`, in
`common/serialization`, which write what Java's write, byte for byte:

<!-- snippet: fragment -->
```js
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');

const producer = new KafkaProducer({ configs, keySerializer: new StringSerializer(), valueSerializer: new StringSerializer() });
// or, the same through the configuration (both are a KafkaProducer<string, string> in TypeScript):
const same = new KafkaProducer({ ...configs, 'key.serializer': () => new StringSerializer(), 'value.serializer': () => new StringSerializer() });
```

A function in a config key may also return a Promise of the serializer, as a
Schema Registry serializer's does when it fetches what it needs first. The
constructor can't wait, so it throws `ConfigError` for one; build the producer
with `await KafkaProducer.create(...)` instead *(js-only)*. It takes the
constructor's arguments, awaits each function in turn, the key's first, and
then builds the producer as the constructor does, with no network call of its
own. A function that throws, or whose Promise rejects, rejects it with
`KafkaError` "Failed to construct kafka producer", whose `cause` is the
failure, and the serializers already made are closed. `Admin.create()` stays
synchronous: it is Java's factory, and the admin client takes no serializers.
`MockProducer` takes no serializer config keys, so it has no `create()`.

<!-- snippet: fragment -->
```js
const producer = await KafkaProducer.create({
  ...configs,
  'schema.registry.url': 'http://localhost:8081',
  'value.serializer': async ({ configs: given }) => {
    // A Schema Registry serializer would fetch its schema from
    // given['schema.registry.url'] here, before the producer is built.
    await Promise.resolve(given['schema.registry.url']);
    return new StringSerializer();
  },
});
```

`StringSerializer` and `UUIDSerializer` write UTF-8 only, with no
`configure()` *(deviation: Java's read a charset from
`key.serializer.encoding`, `value.serializer.encoding` or
`serializer.encoding`)*, so those keys are unknown keys, which the core lists.
A built-in serializer given a value of another type throws
`SerializationError`, and a number beyond its Java type `RangeError`. A
function given as a serializer argument throws `TypeError` "did you forget
`new`?". A class name, a serializer object or a class in a config key throws
`ConfigError`, with the hint "did you mean `() => new X()`?" naming the
class.

What a serializer throws, or its Promise rejects with, is answered as Java's
`KafkaProducer` answers it. An `ApiError` (any class from `common/errors`
whose Java class extends `ApiException`) does not reject `send()`: the
callback runs once, with the error and metadata whose topic is the record's,
whose partition is the record's or -1, and whose other fields are -1, and
`send()` resolves to a done, failed `KafkaFuture`, whose `get()` rejects with
an `ExecutionError` around the error. A `TypeError`, or a built-in
serializer's `SerializationError` for a value of another type, rejects
`send()` as a `SerializationError`, "Can't convert key of class Buffer to
class StringSerializer specified in key.serializer" (or `value`), what was
thrown its `cause`; the classes are JavaScript's names, not Java's. Anything else
rejects `send()` as it is. `MockProducer` passes every serializer error out
as it is, as Java's mock does.

### Headers

`Header`, `RecordHeader` and `Headers` are in `common/header`, with Java's
members. `Header` is Java's interface, with `key()` and `value()`, and
`RecordHeader` is the class you build one with: `new RecordHeader({ key,
value })`, then `header.key()` and `header.value()`. The value is bytes or
`null`, as Java's `byte[]`: it is taken as a `Uint8Array` (a `Buffer` is one),
so a string value throws `TypeError`: encode it first. `Headers` keeps Java's
methods: `add(header)`, `add({ header })` or `add({ key, value })`, `remove(key)`,
`lastHeader(key)`, `headers(key)`, `toArray()`, iteration
(`for (const header of headers)`) and Java's `toString()`; `new Headers()`,
`new Headers(headers)` or `new Headers({ headers })`.

Where headers are taken (`ProducerRecord`'s `headers`, `new Headers(...)`),
they are a `Headers` or an iterable of `Header` objects and `[key, value]`
pairs, in any order; a pair becomes a new `RecordHeader`:

<!-- snippet: fragment -->
```js
const { Headers, RecordHeader } = require('@confluentinc/kafka-javascript/common/header');
const record = new ProducerRecord({
  topic: 'demo', partition: null, key: 'k', value: 'v',
  headers: [new RecordHeader({ key: 'trace', value: Buffer.from('abc') }), ['flag', null]],
});
record.headers.add({ key: 'more', value: Buffer.from([1]) });
```

`Headers` and `RecordHeader` are plain classes that hold their own data, as
Java's do. A `RecordHeader` keeps the key and the value you give it, without
copying them, and `header.value()` is a `Buffer` over the same memory, the
same `Buffer` on every call: a later write to those bytes changes the
header's value, as in Java. A `Headers` holds the very `Header` objects you
add, so a header read back from it is the object you added, and stays as it
is however the `Headers` changes later. A `Header` is any object with
`key()` and `value()` methods, as Java takes any implementation of its
interface; give one of your own to `add` by name, `add({ header })`, as a
plain object on its own is read as `{ key, value }`, so TypeScript takes only
a `RecordHeader` on its own.
An iterator over a `Headers` sees a change made during the iteration, as a
JavaScript array's iterator does, and throws nothing *(deviation: Java's
throws `ConcurrentModificationException`, on a best-effort basis. Why: the
headers are a JavaScript array, as Python's are a Python list)*.

A record's `headers` is its own `Headers` (an empty one when it has none),
holding the headers given, as Java's `new RecordHeaders(headers)`. `send()`
makes it read-only once the serializers have run: a later `add` or `remove`
throws `IllegalStateError` "RecordHeaders has been closed.", as in Java. Only
then does the client copy the headers for the client core, each key as its
UTF-8 bytes, so a key holding a NUL makes `send()` reject with `TypeError` and
a lone surrogate is sent as `?`. The headers become read-only before the
core's metadata wait *(deviation, as in Python: Java makes them read-only
after that wait, so in Java a record whose send times out on metadata keeps
writable headers. Why: the serializers run in JavaScript before the record
reaches the core)*. `MockProducer` leaves them writable, as Java's mock does.

### MockProducer

`MockProducer` is Java's mock of the producer, for testing code that uses
Kafka. It implements `Producer`, and it is the client core's own mock, so it
answers as the real client does, with Promises and futures. Its records are
the app's own: `history()` returns the very `ProducerRecord`s sent, key and
value as given, which the mock holds until `clear()`. Its serializers run on
every send, each with its own fresh empty `Headers`, as Java's mock runs them.
Every record goes to partition 0, as with Java's empty-cluster mock. A
callback runs inside the mock call that completes its record (`send()` with
`autoComplete`, `completeNext()`, `errorNext()` or `flush()`), and what it
throws comes out of that call, as in Java (its record's future still
completes: Java's would stay incomplete, and `flush()` completes every waiting
record before it rejects with the first throw, where Java's stops at it).
The mock's callbacks run one at a time, in completion order, as the
producer's do: one that waits for its turn behind an earlier callback's
Promise runs once that settled, after `completeNext()` or `errorNext()`
returned, and what it throws is kept, as a rejection is.
A callback's Promise that rejects is the callback's error too, and nothing
logs it: `send()` with `autoComplete` waits for it and rejects with it, and
`flush()` rejects with it. After `completeNext()` or `errorNext()`, which
return before the Promise settles, the error is kept, oldest first, and the
next `send()`, `flush()` or `close()` rejects with the oldest, once, as
Python's async mock does. `flush()` and `close()` wait for the callbacks
waiting for their turn and every callback Promise already started, so no
error is lost; with a kept error, `flush()`
still completes the waiting records and waits for their callbacks before it
rejects. Only a record's own `send()` gets its callback's error: a `send()`
made inside a callback, or one that runs callbacks a pending `flush()`
completed, leaves those errors to their own calls. With `autoComplete`, a
`send()` made from a callback's synchronous part runs its own callback in its
turn, once that callback and its Promise settled, and settles after it,
rejecting with that callback's error, as Java's nested `send()` throws it, so
a callback that awaits it never settles; a `completeNext()` or `errorNext()`
made there cannot wait, so the next record's callback runs in its turn and
its throw comes out of the outer completing call, or is kept when none runs
it. A `close()` called inside one of the mock's callbacks before its first
`await` does not wait for the callbacks, as Python's async mock, but only
from a callback the core runs in its drain: one that waited for its turn is
as after that `await`. After that `await`,
`close()` waits for that callback, and a `flush()` from a callback does
too, unless a flush error is set, which it rejects with at once, as Java's;
so a callback that awaits either otherwise never settles (`KafkaProducer`
refuses a `flush()` and closes at once in its own callbacks, before or after
their first `await`, a check the mock doesn't make, as Java's mock doesn't).
Java's public error fields are
setters, and each call throws the very error it was given:

```js
const { MockProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

const mock = new MockProducer({ autoComplete: false, partitioner: null, keySerializer: null, valueSerializer: null });
const record = new ProducerRecord({ topic: 'orders', key: 'k', value: { id: 1 } });
const future = await mock.send(record);
mock.completeNext();
console.log((await future.get()).offset, mock.history()[0] === record); // 0n true
mock.setSendException(new Error('broker down')); // send() now rejects with this error
await mock.close();
```

Its transactions are Java's mock's, over the core's mock: the five calls
return Promises, as the producer's do, `fenceProducer()` fences the mock,
`transactionInitialized()`, `transactionInFlight()`,
`transactionCommitted()`, `transactionAborted()`, `sentOffsets()` and
`commitCount()` (a `bigint`) read its state, `uncommittedRecords()` returns
the app's own records of the transaction in flight, `uncommittedOffsets()`
its offsets and `consumerGroupOffsetsHistory()` those of each commit, each a
`Map` of group id to `TopicPartitionMap`, new on each call. Java's five
error fields are setters, as `sendException` is (`setInitTransactionException`
to `setAbortTransactionException`):

```js
const { MockProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

/** @type {MockProducer<string, string>} */
const mock = new MockProducer();
await mock.initTransactions();
await mock.beginTransaction();
await mock.send(new ProducerRecord({ topic: 'orders', key: 'k', value: 'v' }));
console.log(mock.uncommittedRecords().length, mock.history().length); // 1 0
await mock.commitTransaction();
console.log(mock.transactionCommitted(), mock.commitCount(), mock.history().length); // true 1n 1
await mock.close();
```

Where the mock's transactions differ from Java's mock:

- `commitTransaction()` and `abortTransaction()` flush first, as Java's do,
  and a callback that throws or rejects then rejects them, but the
  transaction is committed or aborted all the same, where Java's mock stops
  at the throw with the transaction still in flight.
- Awaited from one of the mock's own callbacks, a commit or abort never
  settles, unless it fails first (an error set with
  `setCommitTransactionException` or `setAbortTransactionException`): it
  waits for that callback, where Java's mock just commits. The mock refuses
  no transaction call in its callbacks, as Java's mock doesn't.
- `sendOffsetsToTransaction()` with a `null` `groupMetadata` rejects with
  `IllegalArgumentError` "Consumer group metadata could not be null", where
  Java's mock throws `NullPointerException`.
- A transaction call made while another is pending rejects with
  `ConcurrentModificationError` "Transactional methods of KafkaProducer are
  not safe for concurrent access.", as the producer's does, where Java's mock
  answers each call from its state ("MockProducer has already been
  initialized for transactions.", "Transaction already started", "There is
  no open transaction.").
- The records an abort drops stay held until `clear()`, as every record the
  mock took is.

A mock keeps Node running until it is closed, or until it's garbage collected
and destroyed, as a producer does, and a call made on a closed mock keeps Node
running until that call settles; once unreferenced it is collected, closed or
not, sends still waiting included. Left out:
Java's constructor taking a `Cluster` (the mock's cluster is always empty, so
the partitioner is never called), and the telemetry and metric-subscription
calls (the producer package's documentation lists them).

### Data objects, enums and constructors

`ProducerRecord`, `RecordMetadata`, `TopicPartition` and `Node` are data objects: Java's getters are
public `readonly` fields, set once in the constructor (`record.topic`,
`metadata.offset`, `metadata.hasOffset`), so `{ ...metadata }`,
`JSON.stringify` and `structuredClone` keep them. Java's `-1` and `null` are
kept as Java returns them (`offset` is `-1n` when `hasOffset` is `false`).
A Java `long` is a `bigint`: `metadata.offset`, `metadata.timestamp` and
`record.timestamp` read as bigints, exact at every value, and a timestamp
given to `ProducerRecord` is a bigint or a whole number up to 2^53 - 1 (a
larger number throws `RangeError` rather than rounding). `JSON.stringify`
writes a bigint as a decimal string, such as `"42"`, which `BigInt()` reads
back exactly. A Java `int`, such as a partition, stays a number, and one
outside Java's range throws `RangeError`. A data object is frozen: a
field cannot be reassigned (in strict mode the assignment throws
`TypeError`), so `send()` sends what its constructor checked. A record's
`headers` is
a `Headers`, a class with methods: `JSON.stringify` writes it as its array of
headers, and `structuredClone` as an empty object. Every other
class keeps Java's getters as methods (`future.isDone()`, `header.key()`,
`partitionInfo.replicas()`). A Java array or collection a method takes is any
iterable (`new PartitionInfo({ ..., replicas: new Set(nodes) })`), and one it
returns is a new array each call. `TopicPartition`, `Node` and
`PartitionInfo` have Java's `equals` and `hashCode`.

A map keyed by `TopicPartition` is a `TopicPartitionMap`, and a set of them
the client returns a `TopicPartitionSet` (both *js-only*): JavaScript's `Map`
and `Set` compare object keys by identity, so these key each entry by
`'<topic>:<partition>'` and keep the original `TopicPartition`s, which
`keys()`, `entries()` and iteration return. `get()` returns `null` for a
missing key, `size` is a property, as on `Map` (`map.size > 0`; `map.size()`
throws `TypeError: map.size is not a function`), `toString()` is Java's text
(`{orders-0=5}`), and `JSON.stringify` writes a map's entries by the string
key (`{"orders:0":"5"}`, a bigint as a decimal string) and a set as its array.
Where Java takes a `Map<TopicPartition, V>`, pass a `TopicPartitionMap`:
`new TopicPartitionMap([[new TopicPartition({ topic: 'orders', partition: 0 }), 5n]])`.

The enums, `SecurityProtocol` and `SslClientAuth`, have Java's `Enum`
methods: `name()`, `ordinal()`, static `values()` and static
`valueOf(name)` (exact, else `IllegalArgumentError` "No enum constant
org.apache.kafka.common.config.SslClientAuth.none"); `JSON.stringify`
writes the name, and so does `toString()`, unless Java overrides it
(`SslClientAuth.REQUIRED.toString()` is `'required'`, as Java's). Java's public
final fields stay fields (`SecurityProtocol.SSL.id`). A constant Java `List`
is a frozen array, and a constant `Set` (`SslConfigs.RECONFIGURABLE_CONFIGS`)
a read-only set whose `add`, `delete` and `clear` throw
`UnsupportedOperationError`.

`KafkaFuture` and the enums are built by the client only: their constructors
are private. `RecordMetadata` has Java's public constructor, `new
RecordMetadata({ topicPartition, baseOffset, batchIndex, timestamp,
serializedKeySize, serializedValueSize })`.

### `send` in two steps

`send({ record, callback })` returns a `Promise<KafkaFuture<RecordMetadata>>`,
the shape of Java's `send()`, which blocks until the record is in the
producer's buffer and then returns a `Future`:

1. The `send()` Promise resolves once the record has been **handed over** to
   the producer: at once, or after waiting up to `max.block.ms` for metadata
   or buffer memory. It rejects with the error Java's `send()` would throw (a
   closed producer, a bootstrap resolution failure, ...); such an error never
   reaches the callback, so do not leave a `send()` Promise unhandled.
2. The future's `get()` resolves at **delivery** with the record's
   `RecordMetadata`, or rejects with an `ExecutionError` (Java's
   `ExecutionException`) whose `cause` is the delivery error. The callback,
   when given, runs first, on the JS thread, and receives the delivery error
   itself: from the event loop, or inside a later `send()` call, which runs
   the callbacks already due before handing its record over. A future whose
   `get()` is never called raises no unhandled rejection, and neither do the
   futures that depend on it; a `get()` Promise that is dropped does, as any
   rejected Promise. `isDone()` and `isCompletedExceptionally()` tell its
   state; `cancel()` returns `false` (Java's `FutureRecordMetadata`).

`KafkaFuture` has Java's other members too, each taking its parameter on its
own or by name: `get(timeout)` (a `Duration`; the root package's
`TimeoutError`, Java's `java.util.concurrent.TimeoutException`, when it elapses),
`getNow(valueIfAbsent)`, `thenApply(fn)` and `whenComplete(action)` (called
as `fn(value)` and `action(value, error)`, the raw error), `toCompletionStage()`
(a `Promise` settling with the future, rejecting with the raw error), and the
static `KafkaFuture.completedFuture(value)` and `KafkaFuture.allOf(futures)`.
A plain object is always the options object, so it is passed by name,
`KafkaFuture.completedFuture({ value: obj })` or
`future.getNow({ valueIfAbsent: obj })` (generic code should always do so);
any other value may be given on its own. In TypeScript that is a primitive,
`null`, an array, a function, a `Map`, `Set`, `Date`, `ArrayBuffer`,
`DataView` or typed array (`Buffer` included), the values no plain object can
be; an instance of another class goes by name there, while plain JavaScript
also takes it on its own.
The futures these make can be cancelled, `cancel(true)`, which completes them,
and their own dependants, with a `CancellationError` (Java's
`CancellationException`), never the record's future they come from.

**Ordering is the caller's.** Records from code that awaits each `send()`
before the next reach the producer in that order (records to one partition
are appended in send order) and are covered by a following `flush()` or
`close()`: when `flush()` resolves, every such record's future is done.
Sends that are not awaited one by one (e.g. `Promise.all(records.map((record) =>
producer.send({ record })))`) are concurrent, like Java `send()` calls on several
threads: there is no order between them, and a `flush()` or `close()`
started before they resolved does not wait for them.

**Keys and values are not copied.** The client reads a `Buffer` or
`Uint8Array` key or value after `send()` returns. Don't write to it, transfer
it or resize it until the Promise from `send()` settles; awaiting `send()` is
enough. A serializer must return a new Buffer for each record. A `Buffer`
over a `SharedArrayBuffer` is borrowed the same way: if other workers share
the Buffer's memory, they mustn't write to it until then either. Header
values are copied during `send()`.

**Strings are encoded as Java encodes them.** A string key or value needs a
serializer: `new StringSerializer()` encodes it to UTF-8 as Java's
`StringSerializer` does (`String.getBytes(UTF_8)`), and without one a string
key or value throws `TypeError` pointing to it. A lone surrogate, which UTF-8
cannot hold, becomes `?`, where Node's own `Buffer.from` writes U+FFFD.
Header keys and config keys and values are encoded the same way; topic names
are not.

**Close every producer.** A producer keeps Node running from the moment it's
created until `close()` closes it, as KafkaJS and 1.x do from `connect()` to
`disconnect()`, so no pending send is cut off by Node exiting in the middle
of an `await`. A script that never calls `close()` doesn't exit on its own
until the producer is garbage collected and destroyed, which the core then
finishes (it sends the records it holds). A producer isn't collected while a
call waits, a future is pending or a delivery callback hasn't run, and when
it's collected is up to the garbage collector *(deviation: Java's client
threads are daemon threads, so a program can exit with a client still
open)*. Once closed, a producer no
longer holds Node, and its native client is released when the producer is
garbage collected; a call made on a closed producer keeps Node running until
that call settles, as Java's call returns. A call made after `close()` goes to
the client, which answers as Java's does: `send()` rejects with
`IllegalStateError` "Cannot perform operation after producer has been
closed", `flush()` and a second `close()` resolve, and `partitionsFor()`
answers from the metadata the producer holds, or rejects with `KafkaError`
"Requested metadata update after close" for a topic it holds none for. A
`process.exit()` runs no cleanup: the process ends at once and the unsent
records are lost, as Java's daemon I/O thread loses unsent records at JVM
exit. The preview doesn't support clients in worker threads. Create clients
in the main thread, and send plain data to and from workers (Limitations,
below).

`examples/producer.js` produces one record, awaiting its hand-over and then
its delivery, and prints its metadata:

```bash
docker run -d --rm --name kafka-js -p 9092:9092 apache/kafka:4.3.1
docker exec kafka-js /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic js-demo --partitions 1 --replication-factor 1
node javascript/examples/producer.js localhost:9092 js-demo k1 hello-from-node
# RecordMetadata topic=js-demo partition=0 offset=0 timestamp=...
```

Any consumer reads it back, e.g. the Python verifiable consumer (after
`make build-python`):

```bash
venv/bin/python python/verifiable_clients/verifiable_consumer.py --bootstrap-server localhost:9092 \
  --topic js-demo --group-id js-verify --group-protocol consumer --max-messages 1 --verbose \
  --reset-policy earliest
```

[`examples/README.md`](examples/README.md) lists every example, the 45 admin
ones included, and how to run them.

## The consumer

`KafkaConsumer` (`@confluentinc/kafka-javascript/consumer`) is Java's
consumer, of the KIP-848 group protocol, over the Rust client's C FFI. Its
waiting methods return Promises (`poll()`, `subscribe()`, `assign()`, the
commits, the seeks, the offset and metadata queries, `close()`), while
`assignment()`, `subscription()`, `paused()`, `groupMetadata()`,
`metrics()` and `wakeup()` answer at once, as their Java counterparts do.
Every consumer sets `group.protocol: 'consumer'`, the only group protocol
the client has.

```js
const { StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');

const consumer = new KafkaConsumer({
  configs: {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'demo-group',
    'group.protocol': 'consumer',
    'auto.offset.reset': 'earliest',
  },
  keyDeserializer: new StringDeserializer(), // without deserializers keys and values are Buffers
  valueDeserializer: new StringDeserializer(),
});
await consumer.subscribe(['demo']);
let printed = 0;
while (printed === 0) {
  const records = await consumer.poll(1000); // waits up to a second; 0 means "don't wait"
  for (const record of records) {
    console.log(record.topic, record.partition, record.offset, record.key, record.value);
    printed++;
  }
}
await consumer.commitSync(); // the offsets after the records poll() returned
await consumer.close();
```

A consumer keeps Node running from its creation until `close()` closes it,
or until it's garbage collected and destroyed, as with the producer: close
every consumer, or `await using` it. A waiting call made on a closed consumer
rejects with Java's `IllegalStateError` "This consumer has already been
closed.", and the synchronous getters throw an `IllegalStateError` with the
core's text of it (Limitations). The consumer takes one call at a time, as
Java's does: a call made while another is pending rejects with
`ConcurrentModificationError` "KafkaConsumer is not safe for multi-threaded
access.", `wakeup()` and `metrics()` excepted. `examples/consumer.js` subscribes, polls, prints and
commits.

### Deserializers

A consumer runs its deserializers in JavaScript, inside `poll()`, after the
core returned the records. A deserializer is an object
`{ deserialize({ topic, headers, data }), close?() }`, given as a constructor
argument, or made by a function `({ configs, isKey }) => deserializer` in
`key.deserializer` / `value.deserializer`, as the producer's serializers are.
Java's built-in deserializers are classes, built with `new`:
`StringDeserializer`, `ByteArrayDeserializer`, `ShortDeserializer`,
`IntegerDeserializer`, `LongDeserializer`, `FloatDeserializer`,
`DoubleDeserializer`, `BooleanDeserializer`, `UUIDDeserializer` and
`VoidDeserializer`, in `common/serialization`, which read what Java's read.
A deserializer is not called for a `null` key or value, and it gets the
record's own `Headers` and a `Buffer` over the fetched bytes. It may return a
Promise, which `poll()` awaits. The consumer closes both deserializers when
it is closed. The keys a serde config function reads reach the core, which
lists the ones it doesn't use *(deviation: Java marks them used, so Java
doesn't list them)*. A function that returns a Promise in a
config key needs `await KafkaConsumer.create(...)`, which awaits each such
function, the key's first, and then builds the consumer as the constructor
does *(js-only)*:

<!-- snippet: fragment -->
```js
const typed = await KafkaConsumer.create({
  ...configs,
  'key.deserializer': () => new StringDeserializer(),
  'value.deserializer': async ({ configs: given }) => {
    // A Schema Registry deserializer would fetch what it needs here.
    await Promise.resolve(given['schema.registry.url']);
    return new StringDeserializer();
  },
});
```

When a deserializer throws or rejects, `poll()` returns the records before
the one that failed, or, when there are none, rejects with
`RecordDeserializationError`, with Java's message and payload (`err.offset()`,
`err.topicPartition()`, ...) and what was thrown as its `cause`. The consumer
seeks back, so each later poll fails on that record again until the app
seeks past it: `await consumer.seek({ partition: err.topicPartition(), offset:
err.offset() + 1n })` *(deviation, as in Python: Java's consumer never moves
past the record; here the core's poll has, and the binding seeks back)*.

**The deserializer window** *(deviation, accepted on 2026-11-27)*. While
`poll()` awaits a deserializer's Promise, or seeks back after a failure, the
core has already answered its poll, so another call on the consumer goes
through meanwhile, where Java's `poll()` holds the consumer until it returns:
`position()` answers past the whole batch, and `assignment()`, `pause()`,
`resume()` and a second `poll()` go through. Code that needs Java's guarantee
makes no other call on the consumer while such a `poll()` is pending.

### `poll()` and the records

`poll(timeout)` resolves to a `ConsumerRecords`: iterate it, or read
`records.records(tp)` / `records.records(topic)`, `count()`, `isEmpty()`,
`partitions()` and `nextOffsets()`. A `ConsumerRecord` is a frozen data
object, read through fields (`record.topic`, `record.offset`, a `bigint`,
`record.key`, `record.headers`, a `Headers` of its own, never `null`).

**Keys and values are not copied.** A key or value from `poll()` points into
the memory the client fetched, and a value you keep holds that whole fetch in
memory. To keep a value for long, copy it with `Buffer.from(value)`. For
example, a consumer that kept one 100-byte value of each poll, with the default
settings, held about 210 KiB of memory per value kept (424 MiB for 2,064
values), against 0.2 MiB for their copies (Apple M5 Max, Node.js 22,
`tools/consumer-measurements/measure.js`). A deserializer's result holds nothing of the fetch unless it keeps the
`Buffer` it was given (`ByteArrayDeserializer` returns that very `Buffer`).
Electron doesn't allow external buffers, so on Electron the client copies each
consumed key and value. Header values are always copies.

### `subscribe()`, `assign()` and `SubscriptionPattern`

`subscribe(topics)` (any iterable of topic names) and
`subscribe({ topics, callback })` join the group named by `group.id`;
`assign(partitions)` reads the partitions given, with no group, its commits
still needing a `group.id`. A pattern is a `SubscriptionPattern`, which the
broker matches against the whole topic name with RE2/J (KIP-848): a `RegExp`
throws `TypeError` pointing to it, so `/^orders-/` becomes
`new SubscriptionPattern('orders-.*')`. `unsubscribe()` leaves the group.

### The rebalance listener

A `ConsumerRebalanceListener` is an object with `onPartitionsRevoked`,
`onPartitionsAssigned` and the optional `onPartitionsLost`, each taking one
object, `({ partitions })`, a `TopicPartitionSet`. A listener without
`onPartitionsLost` gets Java's default, which calls `onPartitionsRevoked`.
The methods run on the JavaScript thread inside the waiting call that
delivers them (`poll()`, `unsubscribe()`, `close()`), which settles only
after they finish, as Java's `poll()` returns only after its listener
returned: a method may return a Promise, which that call awaits, and the
rebalance does not go on until it settles. So a listener must finish, and
must await what it starts, such as the commit of the offsets it is about to
lose:

<!-- snippet: fragment -->
```js
await consumer.subscribe({
  topics: ['orders'],
  callback: {
    onPartitionsRevoked: async ({ partitions }) => {
      await consumer.commitSync(); // runs while the listener's Promise is pending
    },
    onPartitionsAssigned: ({ partitions }) => console.log(`assigned ${partitions}`),
  },
});
```

**The window.** While a listener's or commit callback's Promise is pending,
from any code (a timer's included), the calls a listener needs work:
`commitSync()`, `commitAsync()`, the seeks, `pause()`, `resume()`,
`position()`, `committed()`, `partitionsFor()`, `listTopics()`,
`offsetsForTimes()`, `beginningOffsets()`, `endOffsets()`, `currentLag()`,
`assignment()`, `paused()`, `groupMetadata()` and `wakeup()`, and
`metrics()` answers. `poll()`, `subscribe()`, `assign()`, `unsubscribe()`,
`close()` and `subscription()` reject or throw with
`ConcurrentModificationError` *(deviation, as in Python: Java's listener may
call them; the core's callback handle has no form of them, KIP-1306)*.

What a listener throws, or rejects with, comes back as the very same value,
where Java's consumer has it: from `poll()` and `unsubscribe()` a
`KafkaError` as itself and anything else as the `cause` of
`KafkaError('User rebalance callback throws an error')`, and from `close()`
inside `KafkaError('Failed to close kafka consumer')`. A listener whose
Promise never settles has no time limit, as in Java: it holds the call that
runs it, and `wakeup()` doesn't end it.

### Commits

`commitSync()` and `commitAsync()` keep Java's names, and both return
Promises. `commitSync()` (with no offsets, the offsets after what `poll()`
returned; or `commitSync(offsets)`, a `TopicPartitionMap` of
`OffsetAndMetadata`) settles when the broker answers, retrying until it
succeeds, fails with an error that can't be retried, or runs out of time.
`commitAsync()` settles once the core has taken the commit, and the
broker's answer goes to its optional `callback`, `({ offsets, exception }) =>
...`, which runs inside the next waiting call (`poll()`, `commitSync()`,
`close()`). Without a callback, a failed `commitAsync()` reaches no caller,
as in Java, which only logs it. Await both: a commit that isn't awaited
keeps the consumer busy. A callback's `offsets` is `null` for a failed commit
and for an empty map committed, as Java's is; it may return a Promise, which
the call that runs it awaits. What it throws comes back from `commitSync()`
and `commitAsync()` as itself, from `poll()` a `KafkaError` as itself and
anything else inside a `KafkaError` built from it, and from `close()` as the
`cause` of `KafkaError('Failed to close kafka consumer')`.
`commitAsync({ offsets, callback: null })` rejects with a `TypeError`, where
Java's commits without a callback *(deviation)*: pass a callback with the
offsets, or commit them with `commitSync(offsets)`.

### `wakeup()` and stopping the poll loop

`wakeup()` is a plain synchronous method, callable from any code on the
consumer's thread, such as a signal handler: the waiting call, or the next
one, rejects with `WakeupError`, once. `close()` during a pending `poll()`
fails, as in Java, so stop the loop first:

<!-- snippet: fragment -->
```js
const { WakeupError } = require('@confluentinc/kafka-javascript/common/errors');

process.once('SIGINT', () => consumer.wakeup());
try {
  for (;;) {
    for (const record of await consumer.poll(1000)) handle(record);
  }
} catch (e) {
  if (!(e instanceof WakeupError)) throw e;
} finally {
  await consumer.close(); // once the loop has ended
}
```

### Calls inside a callback

- **Don't wait for the call that runs the callback.** A listener or commit
  callback runs inside the waiting call that delivers it, which settles only
  once the callback has. A callback that awaits that call, or anything that
  happens only after it (the poll loop's next round, a Promise the loop
  resolves), never settles, and neither does the call.
- **Await every call you make on a consumer**: a call that isn't awaited
  keeps the consumer busy, and the next call is refused (Commits, above). A
  consumer with a call still waiting stays reachable until that call's answer
  has run, a call made after `close()` included, so garbage collection never
  frees it under a pending call and runs no JavaScript.

### MockConsumer

`MockConsumer` is Java's mock of the consumer, for testing code that uses
Kafka. It implements `Consumer` and is the client core's own mock, reached
as `KafkaConsumer` is: its waiting methods return Promises, it takes one call
at a time, and it keeps Node running until `close()`, or until it's garbage
collected and destroyed, so a test closes every mock. It takes no deserializers, so its type arguments are written, as
Java's are:

```js
const { TopicPartition, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ConsumerRecord, MockConsumer } = require('@confluentinc/kafka-javascript/consumer');

/** @type {MockConsumer<string, string>} */
const mock = new MockConsumer('earliest');
const tp = new TopicPartition({ topic: 'orders', partition: 0 });
await mock.assign([tp]);
mock.updateBeginningOffsets(new TopicPartitionMap([[tp, 0n]])); // where 'earliest' starts, as Java's mock needs
mock.addRecord(new ConsumerRecord({ topic: 'orders', partition: 0, offset: 0, key: 'k', value: 'v' }));
const records = await mock.poll(0);
console.log(records.count(), [...records][0].value); // 1 v
await mock.close();
```

`poll()` returns the very records `addRecord()` was given, and an error given
to `setPollException()` or `setOffsetsException()` comes back as the very
same object, once. `rebalance()` and `losePartitions()` run the listener.
Where the core's mock differs from Java's, it does as the core's does: the
consumer package's documentation lists each place.

## Transactions

A `KafkaProducer` with a `transactional.id` writes its records in
transactions, with Java's five calls under Java's names, each returning a
Promise: `initTransactions()` once, then, for each transaction,
`beginTransaction()`, the sends, and `commitTransaction()` or
`abortTransaction()`. A consume-transform-produce loop also sends its
consumer's offsets with `sendOffsetsToTransaction()` (Exactly once, below).
Await each call before the next.

```js
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { AuthorizationError, OutOfOrderSequenceError, ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

const producer = new KafkaProducer({
  configs: { 'bootstrap.servers': 'localhost:9092', 'transactional.id': 'demo-txn' },
  keySerializer: new StringSerializer(),
  valueSerializer: new StringSerializer(),
});
try {
  await producer.initTransactions();
  await producer.beginTransaction();
  try {
    const keys = ['a', 'b', 'c'];
    await Promise.all(keys.map((key) => producer.send(new ProducerRecord({ topic: 'demo', key, value: `value-${key}` }))));
    await producer.commitTransaction();
    console.log(`committed ${keys.length} records`);
  } catch (e) {
    // The producer can't go on after these: close it (below).
    if (e instanceof ProducerFencedError || e instanceof OutOfOrderSequenceError || e instanceof AuthorizationError) throw e;
    // Any other error of the client aborts the transaction, which may then be retried.
    if (e instanceof KafkaError) await producer.abortTransaction();
    throw e;
  }
} finally {
  await producer.close();
}
```

**What a transaction holds.** A send is part of the transaction once its
`send()` Promise has resolved. `commitTransaction()` waits for its delivery,
so there's no need to await `future.get()` first. A send whose Promise hasn't
resolved yet may be left out. So await the sends before the commit, one by
one or together with `Promise.all`, as above. A send still waiting in the
client at the commit, such as one whose serializer returns a Promise, or the
first send to a topic whose metadata the producer is still fetching, reaches
the producer after the commit and is then a send outside a transaction
(below).

**Always await `beginTransaction()`.** It returns a Promise, where Java's
returns at once *(deviation, as in Python)*: a send made before it has
resolved can reach the producer before the transaction has begun, and is then
a send outside a transaction.

**A send outside a transaction**, before `initTransactions()` or between a
commit or abort and the next `beginTransaction()`, rejects with Java's
`IllegalStateError` ("Cannot add partition demo-0 to transaction before
completing a call to initTransactions", or
`Cannot add partition demo-0 to transaction while in state  READY`, with
Java's double space). As in Java, the producer has already taken its record
all the same, and holds it until a transaction writes to its partition: it
is committed with the first later transaction that does, and its callback
runs then. Until then, a commit that doesn't write there waits for it and
rejects with `TimeoutError` after `max.block.ms`, an abort or
`close({ timeout: 0 })` fails it ("Producer is closed forcefully."), and
`close()` waits for it until it expires, after `delivery.timeout.ms`. A send
before `initTransactions()` is held the same way. Don't send it again, or it
may be written twice.

**One transaction call at a time.** A transaction call made while another is
pending rejects, two `commitTransaction()` calls in one `Promise.all`
included, with `ConcurrentModificationError` "Transactional methods of
KafkaProducer are not safe for concurrent access." *(deviation: Java's second
`initTransactions()`, `commitTransaction()` or `abortTransaction()` shares
the pending result, and another call throws `IllegalStateError`. Why: the
client core's answer)*. The exception is a commit or abort that has ended
and waits for its callbacks (The callbacks, below): a call made then, such
as the next `beginTransaction()`, is not refused.

**No timeout argument.** As in Java, no call takes a timeout: `max.block.ms`
bounds each call's work with the broker, after which it rejects with Kafka's
`TimeoutError` (`common/errors`). A `commitTransaction()` or
`abortTransaction()` that has ended then waits for its callbacks with no time
limit (The callbacks, below). After a timed-out `initTransactions()`,
`commitTransaction()` or `abortTransaction()`, only that call may be retried:
after a `commitTransaction()` that timed out, `abortTransaction()` rejects with
`IllegalStateError` "Cannot attempt operation `abortTransaction` because the
previous call to `commitTransaction` timed out and must be retried". A
timeout does not mean the request never reached the broker.

**Errors that close and errors that abort.** As in Java's `KafkaProducer`
example: a `ProducerFencedError` (another producer with the same
`transactional.id` has started, or the admin client's `fenceProducers()`
fenced this one), an `OutOfOrderSequenceError` or an `AuthorizationError`
leaves the producer unusable, and only `close()` is left; any other
`KafkaError` aborts the transaction, which the app may then retry. A send
that failed inside the transaction, such as a record too large, makes
`commitTransaction()` reject, and `abortTransaction()` then succeeds.
`examples/transactional_producer.js` handles them so.

**The callbacks.** `commitTransaction()` resolves only once the callbacks of
the transaction's records have run and their Promises have settled, as
Java's returns after its callbacks; a callback that throws or rejects does
not stop the commit. Once the commit or abort has succeeded, that wait has
no time limit: a slow callback Promise delays the call, and one that never
settles keeps it pending, the transaction already committed or aborted
*(deviation: Java's callbacks run on its I/O thread before the commit ends,
so a slow one makes `commitTransaction()` throw `TimeoutError` after
`max.block.ms`. Why: after a successful commit or abort the client core
waits, with no time limit, for the reports of every earlier send callback.
Goes when: the core bounds that wait by `max.block.ms`, as Java's
`commitTransaction()` is bounded)*. Inside one of a `KafkaProducer`'s own send callbacks,
before or after its first `await`, and in a callback that waited for its
turn, each of that producer's five transaction calls rejects at once with a
`KafkaError` naming the call, on the model of Java's `flush()` text:
"KafkaProducer.commitTransaction() invocation inside a callback is not
permitted because it may lead to deadlock." Nothing is sent and the
transaction is unchanged, so make the call once the callback has returned
*(deviation: in Java four of the calls block the producer's I/O thread there
until `max.block.ms`, and `beginTransaction()` succeeds. Why: a commit or
abort awaited there would end the transaction and then never settle, because
it waits for that same callback)*. A timer or Promise the callback starts is
refused the same way while the callback is pending; another producer's
calls, and a `MockProducer`'s, are not. What is left is the anti-pattern of
the callback section: awaiting the future of the callback's own record, or
of a record sent after it, waits for the callback itself (The callback,
above).

**Closing with a transaction open.** `close()`, at the end of an
`await using` block too, aborts a transaction still open, as Java's close
does;
`close({ timeout: 0 })` leaves it to the transaction coordinator, which
aborts it after `transaction.timeout.ms`, or to the next producer with the
same `transactional.id`, whose `initTransactions()` ends it.

### Exactly once

`sendOffsetsToTransaction({ offsets, groupMetadata })` commits a consumer's
offsets with the transaction: they count only if it commits. `offsets` is a
`TopicPartitionMap` of `OffsetAndMetadata`, the next offset to read for each
partition (`records.nextOffsets()`, or `record.offset + 1n` with the record's
`leaderEpoch`), and `groupMetadata` is the consumer's `groupMetadata()`:

<!-- snippet: fragment -->
```js
const records = await consumer.poll(1000);
await producer.beginTransaction();
await Promise.all([...records].map((record) => producer.send(new ProducerRecord({ topic: 'out', key: record.key, value: record.value }))));
await producer.sendOffsetsToTransaction({ offsets: records.nextOffsets(), groupMetadata: consumer.groupMetadata() });
await producer.commitTransaction();
```

The loop follows Java's rules:

- The consumer has `enable.auto.commit: false` and commits nothing itself, no
  `commitSync()` or `commitAsync()`: otherwise its offsets are committed
  outside the transaction.
- The group metadata comes from the consumer that read the records. After a
  rebalance it no longer matches the group, and the transaction fails with an
  error to abort on, such as `CommitFailedError`.
- After an abort, the consumer seeks back to the group's committed offsets
  (`committed()`), or the aborted input is skipped.
- A consumer of the output that must see only committed records reads with
  `isolation.level: 'read_committed'`, the client's default (Java's is
  `read_uncommitted`).

Any `ConsumerGroupMetadata` is taken, a `MockConsumer`'s too, as in Java.
`examples/exactly_once.js` is the whole loop.

## The admin client

The admin client is Java's `Admin`: the 45 calls the C FFI has, from
`createTopics` to `unregisterController`, with their `*Options` and
`*Result` classes (`@confluentinc/kafka-javascript/admin`), and the classes
they take and return from `common`, `common/acl`, `common/config`,
`common/quota`, `common/resource` and `common/security/token/delegation`.
The admin package's documentation lists the members of Java's `Admin` and
`MockAdminClient` left out because the FFI has no entry point for them (the
Raft voter, metadata quorum, metrics, telemetry, share-group and
streams-group calls, among others).

```js
const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { Admin, CreateTopicsOptions, NewTopic } = require('@confluentinc/kafka-javascript/admin');
const { TopicExistsError } = require('@confluentinc/kafka-javascript/common/errors');

const admin = Admin.create({ 'bootstrap.servers': 'localhost:9092' });
try {
  const result = admin.createTopics({                    // returns at once
    newTopics: [new NewTopic({ name: 'orders', numPartitions: 3, replicationFactor: 1 })],
    options: new CreateTopicsOptions({ timeoutMs: 30000 }),
  });
  for (const [topic, future] of result.values()) {      // one future per topic
    try {
      await future.get();
      console.log(`created ${topic}`);
    } catch (e) {
      const cause = e instanceof ExecutionError ? e.cause : e;
      if (cause instanceof TopicExistsError) console.log(`${topic} already exists`);
      else throw e;
    }
  }
  const names = await admin.listTopics().names().get(); // a Set of topic names
  console.log([...names]);
} finally {
  await admin.close();
}
```

### Creating and closing the admin client

`Admin.create(configs)`, or `Admin.create({ configs })`, returns a
`KafkaAdminClient`, whose constructor is private, as Java's `create` is the
way to build one. The configuration is a plain object of Java's keys
(`AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG`, ...), checked by the core as
the producer's is (Configuration, above). The client is ready once created:
there is no `connect()`.

Like a producer, an admin client keeps Node running from its creation until
`close()` closes it, or until it's garbage collected and destroyed, so close
every one. `close()` waits without a time
limit for the calls in flight, as Java's `close()` does; `close(timeout)` or
`close({ timeout })` waits at most that long, milliseconds or a
`Temporal.Duration`, and a negative timeout rejects with
`IllegalArgumentError("The timeout cannot be negative.")`, the client staying
open, as Java's throws. A call made after `close()`
still returns its Result, whose futures fail with the core's error.

On Node.js 24 and later, `await using` closes the client when the block
ends; on Node.js 22, which has no `using` declarations, close it in a
`finally`, as above:

<!-- snippet: fragment -->
```js
await using admin = Admin.create({ 'bootstrap.servers': 'localhost:9092' });
```

### Results and their futures

An admin call is a plain method: it returns its `*Result` at once, as Java's
does, and the work goes on in the background. A form or argument error
throws from the call itself. The Result holds a `KafkaFuture` per key (per
topic, group, partition or resource), and the Result's other methods are
Java's: `values()` (a map from key to future: a `Map` for keys of strings or
broker ids, the key class's map class for value-class keys, such as a
`ConfigResourceMap`), `all()` (a future of the
whole call, failing with the first key's error) and the per-key refinements,
such as `createTopicsResult.numPartitions(topic)`. `await future.get()`
resolves with the key's value, or rejects with an `ExecutionError` (Java's
`ExecutionException`) whose `cause` is the key's error; `whenComplete`,
`thenApply` and `toCompletionStage()` give the error itself.

A future's outcome reaches JavaScript on a later turn of the event loop, not
inside the call, even on `MockAdminClient`, whose calls Java's mock
completes before returning *(deviation: the core answers a completed future
from a task)*: right after a call, `isDone()` is `false` and `getNow()`
returns its argument, and `await future.get()` is unaffected. A future
nobody reads raises no unhandled rejection.

### Options

Each call takes its `*Options` class as the `options` key, built with one
object of its setters' fields (`new CreateTopicsOptions({ validateOnly: true,
timeoutMs: 5000 })`) or through Java's setters
(`new CreateTopicsOptions().validateOnly(true)`). A Java getter and setter of
one name is one method: `options.timeoutMs()` reads and
`options.timeoutMs(5000)` sets; a reader with a Java name of its own keeps it
(`options.shouldValidateOnly()`), and `validateOnly()` with no argument throws
`TypeError`. `timeoutMs` is a Java `Integer`: `null` means
`default.api.timeout.ms`, a negative value is sent as `0`, and a value
outside 32 bits throws `RangeError`. `ListOffsetsOptions` and
`RemoveMembersFromConsumerGroupOptions` keep Java's constructors only
(`new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)`).

### Maps and sets keyed by value classes

A map keyed by a value class is a class of its own *(js-only)*, built as
`TopicPartitionMap` is (Data objects, enums and constructors, above):
JavaScript's `Map` would compare the keys by identity. They are `UuidMap`
and `TopicPartitionReplicaMap` (`common`), `ConfigResourceMap`
(`common/config`), `AclBindingMap` and `AclBindingFilterMap`
(`common/acl`) and `ClientQuotaEntityMap` (`common/quota`), with the set
`MemberToRemoveSet` (`admin`). Each compares keys by the fields Java's
`equals` compares, keeps the original key objects, and has
`TopicPartitionMap`'s methods, `size` a property as on `Map`
(`MemberToRemoveSet` has `TopicPartitionSet`'s). Where Java takes such a map, pass its class
(a `Map` throws `TypeError` with a hint):

```js
const { AlterConfigOp, ConfigEntry } = require('@confluentinc/kafka-javascript/admin');
const { ConfigResource, ConfigResourceMap } = require('@confluentinc/kafka-javascript/common/config');

const resource = new ConfigResource({ type: ConfigResource.Type.TOPIC, name: 'orders' });
const configs = new ConfigResourceMap([
  [resource, [new AlterConfigOp({ configEntry: new ConfigEntry({ name: 'retention.ms', value: '86400000' }), operationType: AlterConfigOp.OpType.SET })]],
]);
void configs; // admin.incrementalAlterConfigs(configs)
```

A map keyed by strings that a call takes (`createPartitions`,
`updateFeatures`, the group specs of `listConsumerGroupOffsets`) is a `Map`
or a plain object, given under its parameter's name:
`admin.createPartitions({ newPartitions: { orders: NewPartitions.increaseTo(6) } })`.
A map a Result returns keyed by strings or broker ids is a `Map`.

### Admin data classes

The seven `*Description` classes are data objects, as `RecordMetadata` is:
`TopicDescription`, `ConsumerGroupDescription`, `ClassicGroupDescription`,
`MemberDescription`, `TransactionDescription`, `LogDirDescription` and
`UserScramCredentialsDescription`. Java's getters are frozen `readonly`
fields (`description.name`, `description.partitions`). A collection they hold
is a plain one, built with the object, which you may change: the change shows
to everyone holding that object, as with Java's `TopicDescription`. A method
that returns a collection builds a new one on each call:
`NewTopic.replicasAssignments()` and `configs()`, the Results' map accessors
(`values()`, `topicNameValues()`, `topicIdValues()`, `lowWatermarks()`,
`descriptions()`), and the description classes' `toJSON()`. Every other admin class keeps Java's methods, so fields
and methods meet in one expression:
`description.partitions[0].leader().host` (`TopicPartitionInfo.leader()` is a
method; `Node` is a data object). The admin calls also take and return the
data objects of the other packages: `TopicPartition`, `Node` and the
`OffsetAndMetadata` of the group offset calls (`oam.offset`, not
`oam.offset()`). Without the `()` a method read returns the function and
raises no error. The value classes have Java's `equals`,
`hashCode` and `toString()`, and `toJSON()`.

### Admin errors

A key's error is the class of its Java exception, the `cause` of `get()`'s
`ExecutionError`: `TopicExistsError`, `UnknownTopicOrPartitionError`,
`GroupIdNotFoundError`, `SecurityDisabledError` (an ACL call to a broker with
no authorizer), ... (`common/errors`). A wrong form or argument type throws
from the call: `IllegalArgumentError` for a form Java has not, `TypeError`
for a value of the wrong type. A null argument goes to the core, whose
`TypeError` names the C parameter, such as "new_topics must not be null" or
"group_ids must not contain null". Where Java takes the null and fails the
future later, this client refuses it at the call. A `null` that Java stores and reads only later
(a null group id, a `TopicPartition` with a null topic, ...) is a
`TypeError` at the call *(deviation: the C API cannot carry it; the admin
package's documentation lists each)*.

### MockAdminClient

`MockAdminClient` is Java's mock of the admin client, over the client core's
own mock: `new MockAdminClient()` (one broker), `new MockAdminClient({
brokers, controller })`, or `MockAdminClient.create()`, Java's `Builder`,
which also takes its fields in its constructor
(`new MockAdminClient.Builder({ brokers, usingRaftController: true }).build()`).
It implements `Admin`, and adds Java's mock methods the FFI has: `addTopic`,
`markTopicForDeletion`, `controller(node)`, `setFetchesRemainingUntilVisible`,
`timeoutNextRequest`, `updateBeginningOffsets`, `updateEndOffsets` and
`updateConsumerGroupOffsets`.

```js
const { MockAdminClient } = require('@confluentinc/kafka-javascript/admin');
const { Node } = require('@confluentinc/kafka-javascript/common');

const node = new Node({ id: 0, host: 'localhost', port: 9092 });
const mock = new MockAdminClient({ brokers: [node], controller: node });
try {
  mock.addTopic({ internal: false, name: 'orders', partitions: [], configs: null });
  console.log([...(await mock.listTopics().names().get())]); // [ 'orders' ]
} finally {
  await mock.close();
}
```

Where it differs from Java's mock:

- Its futures show their outcome on a later turn of the event loop (Results
  and their futures, above).
- A call Java's mock does not implement (the group calls but `listGroups` and
  a one-group `listConsumerGroupOffsets`, the ACL, quota, SCRAM, transaction
  and producer calls, `createPartitions`, `electLeaders`, ...) returns its
  Result, whose futures fail with `UnsupportedOperationError` and Java's
  mock's message ("Not implemented yet", or "Not implement yet" where Java's
  mock spells it so), where Java's mock throws it from the call.
- `createDelegationToken` with no renewer fails its future with
  `IllegalArgumentError`, where Java's mock throws `IndexOutOfBoundsException`.
- Like the client, it keeps Node running until closed, or until it's garbage
  collected and destroyed.

The admin package's documentation lists every deviation, and the examples
in [`examples/admin/`](examples/README.md) call each of the 45 RPCs.

## Migrating from the earlier development builds

(For 1.x and KafkaJS, see [`MIGRATION.md`](MIGRATION.md).)

The development builds before `4.4.0-beta.1` had another call shape. Every
change below is user-visible. Most turn a call that ran into one that throws
or rejects, so a test run finds them; the rows marked **silent** do not, and
code relying on them keeps running with another meaning: check each.

| Before | Now |
|---|---|
| `send(record, callback)` | `send({ record, callback })`, or `send(record)` without a callback; a second argument is refused with `IllegalArgumentError` |
| a callback `(metadata, error) => ...` | **silent**: `({ metadata, exception }) => ...`, Java's parameter names; an unchanged callback gets the one object as `metadata` and `undefined` as `error`, so its failure branch never runs. It may return a Promise, which is awaited |
| `close({ timeoutMs })` | `close(timeout)` or `close({ timeout })`, a `Duration`: milliseconds or a `Temporal.Duration`, `Infinity` for no limit |
| `new KafkaProducer(configs)` | the same, or `new KafkaProducer({ configs })` |
| `new ProducerRecord({ ... })` with any subset of the fields | exactly one of Java's six constructors: a record with headers or a timestamp names `partition` (`null` lets the producer choose), and `{ topic, partition, value }` is no Java constructor |
| a field set to `undefined` meant "not given" | leave the key out; `undefined` throws `TypeError` (`null` is Java's null), except a config value, which is still dropped |
| headers as `{ key, value }` objects or `[key, value]` pairs, string values accepted | `RecordHeader` objects or `[key, value]` pairs, the value bytes or `null`; a `{ key, value }` object or a string value throws `TypeError` |
| `header.key`, `header.value` | `header.key()`, `header.value()`, Java's methods; the value is a `Buffer` |
| `require('@confluentinc/kafka-javascript').producer`, `.common.errors` (namespaces) | gone: import each package from its own path, `@confluentinc/kafka-javascript/producer`, `.../common/errors`; the root keeps the Java built-in errors and `Duration` |
| `CloseOptions` (a type) | `CloseArgs`, the options of `close(Duration)`, `{ timeout }` |
| `close(undefined)`, `flush(undefined)`, `get(undefined)` were the calls without an argument | they throw (or reject with) `TypeError`: leave the argument out |
| a bare value of the wrong type threw `TypeError` | it fits no overload: `IllegalArgumentError` "… takes one of (…); got a number" |
| a Temporal.Duration with years, months or weeks was an `IllegalArgumentError` | **silent** for `instanceof RangeError`: it is a plain `RangeError` |
| `SslConfigs.RECONFIGURABLE_CONFIGS` a frozen array (`.includes`) | a read-only set (`.has`) |
| `key.serializer` / `value.serializer` reached the core | they take a synchronous function `({ configs, isKey }) => serializer`, which the producer calls once and keeps from the core; a class name, a serializer object or a class throws `ConfigError`, and so does a function returning a Promise, which `await KafkaProducer.create(...)` takes |
| `metadata.offset` / `metadata.timestamp` / `record.timestamp` numbers | bigints, Java's `long`; a timestamp is given as a bigint or a whole number up to 2^53 - 1 |
| a config value was checked against its key's type, and an unknown key's value had to be a string, a number or a boolean | every value is written as a string (`true` as `"true"`, numbers and bigints in decimal, arrays joined with `,`, anything else by `String()`) and the core checks it; `null` and `undefined` leave the key unset |
| the preview warning had the code `CONFLUENT_KAFKA_PREVIEW` | it has no code: filter on its type, `ExperimentalWarning` |
| `record.headers` an array | `record.headers` a `Headers` (Java's methods: `add`, `remove`, `lastHeader`, `headers(key)`, `toArray()`, iteration), made read-only by `send()` |
| `ProducerRecord` / `RecordMetadata` getters | the same names, now own `readonly` fields, which a spread and `JSON.stringify` keep; `structuredClone` / `postMessage` keep every field but `headers`, which becomes `{}` |
| `SecurityProtocol.SSL.name`, `SslClientAuth.REQUIRED.name` | `SecurityProtocol.SSL.name()`, `SslClientAuth.REQUIRED.name()`; the enums also have `ordinal()`, `values()`, `valueOf()` and `toJSON()` |
| `SecurityProtocol.forId(null)` returned `null` | it throws `TypeError` (an unknown number still returns `null`) |
| a failed future's `get()` rejected with the delivery error | **silent** for `instanceof`: it rejects with `ExecutionError`, whose `cause` is the delivery error (the callback still gets the error itself) |
| `err.code`, `err.errorName`, `err.retriable`, `err.apiError` | **silent**: gone, they read `undefined`; classify with `instanceof` (`RetriableError`, `ApiError`, ...), `err.name` as the fallback |
| `new KafkaError(message, { cause })` | `new KafkaError({ message, cause })`, `new KafkaError(message)` or `new KafkaError(cause)`; Java's abstract bases throw `TypeError` when constructed |
| `new QuotaViolationError(message)` and the other errors whose every Java constructor takes a payload | they take Java's payload forms by name (`new QuotaViolationError({ metric, value, bound })`, `new NoOffsetForPartitionError({ partition })`), with Java's getters as methods (`err.partitions()`) |
| `IllegalArgumentError extends Error` | it, and `IndexOutOfBoundsError`, extend `RangeError` |
| `send()` threw on a closed producer or a bad argument | every method returning a Promise rejects instead, and never throws |
| an argument to `flush()` | it is refused: Java's `flush()` takes none |
| a lone surrogate in a string was written as U+FFFD | it is written as `?`, as Java's `StringSerializer` writes it |
| a string key or value was sent as UTF-8 without a serializer | it throws `TypeError` pointing to `StringSerializer`: pass `keySerializer: new StringSerializer()` / `valueSerializer: new StringSerializer()`, or bytes |
| an idle producer let the process exit | a producer keeps Node running until `close()` closes it, or until it's garbage collected and destroyed: close every producer (or `await using` it) |
| `KafkaFuture` had `get()`, `isDone()`, `isCompletedExceptionally()`, `isCancelled()`, `cancel()` | Java's whole `KafkaFuture`: also `get(timeout)`, `getNow`, `thenApply`, `whenComplete`, `toCompletionStage()`, `completedFuture` and `allOf`; `cancel(mayInterruptIfRunning)` takes a boolean |
| the enums guarded their constructors with a run-time token (`RecordMetadata`'s was TypeScript `private` only) | their constructors are TypeScript `private`, with no run-time guard |
| `KafkaFuture` guarded its constructor with a run-time token | it is an abstract class, as Java's is: `new KafkaFuture()` throws `TypeError`, and a subclass may be built |
| Node.js 18 | Node.js 22.14 or newer |

The entry points (`@confluentinc/kafka-javascript`, `/producer`, `/common`,
...) keep their paths, but no index re-exports another package any more. `ProducerRecordOptions` is no longer exported: each Java
constructor is a signature of its own. The `Header` type is no longer
exported from `/producer`: `Header` is now Java's interface, in
`/common/header`, beside `RecordHeader`, the class that builds one
(`import { RecordHeader } from '@confluentinc/kafka-javascript/common/header'`). `Duration` is exported from the
package root.

## Limitations

- **One copy of the package per application.** The client's classes are
  checked by `instanceof`: a `ProducerRecord` made by one copy of the package
  is refused by a `KafkaProducer` of another copy
  (`send(record)` throws `IllegalArgumentError` "send() takes one of (record),
  (record, callback); got a ProducerRecord", and `send({ record })` throws
  `TypeError` "record must be a ProducerRecord"), and an error of one copy is
  no `instanceof` the other copy's classes. A producer reports the errors and
  `RecordMetadata` of the copy that made it, even when the copies share one
  platform package. Make sure npm installs the
  package once (`npm ls @confluentinc/kafka-javascript`; deduplicate with
  `npm dedupe` or an `overrides` entry).
- **No clients in worker threads.** The preview doesn't support clients in
  worker threads. Create clients in the main thread, and send plain data to
  and from workers. A worker that ends with its client still open, through
  `worker.terminate()`, `process.exit()` or an uncaught error, may crash the
  whole process. Nothing refuses a client made in a worker, and a
  client's objects (a producer, a future, a record) stay in the thread that
  made them. A record's fields cross as they are once copied out, except its
  headers: `postMessage` and `structuredClone` copy a `Headers` as an empty
  object, so convert them to `[key, value]` pairs first, which a record on the
  other side takes as they are:

  <!-- snippet: fragment -->
  ```js
  // In a worker: plain data (Buffers and Uint8Arrays cross as Uint8Arrays).
  const message = {
    topic: record.topic, partition: record.partition, timestamp: record.timestamp,
    key: record.key, value: record.value,
    headers: record.headers.toArray().map((h) => [h.key(), h.value()]),
  };
  parentPort.postMessage(message);
  // In the main thread, which owns the producer: a record of its own.
  const copy = new ProducerRecord(message);
  ```

  A delivered record's `RecordMetadata` is a data object: `{ ...metadata }`
  is plain data too.

- **The consumer has the KIP-848 group protocol only.** A consumer without
  `group.protocol: 'consumer'`, or with Java's default, `'classic'`, is
  refused at construction with `UnsupportedOperationError` "Classic group
  protocol is not yet supported in this client; set group.protocol=consumer
  (KIP-848).". Java's `enforceRebalance()`, which Java's KIP-848 consumer only
  logs as unsupported, is not translated *(deviation, as in Python)*.
- **Members left out until the core's C API has them**: the consumer's
  `clientInstanceId()`, `registerMetricForSubscription()` and
  `unregisterMetricFromSubscription()`, and the mock's `schedulePollTask()`,
  `setClientInstanceId()`, `disableTelemetry()`, `injectTimeoutException()`
  and `addedMetrics()`.
- **Where the consumer's core differs from Java's**, the client does as the
  core does:
  - the keys a deserializer config function reads are listed by the core as
    unused, where Java marks them used;
  - `assignment()`, `subscription()`, `paused()` and `groupMetadata()` on a
    closed consumer throw `IllegalStateError` "Rust panic caught at the FFI
    boundary in kafka_consumer_Consumer_assignment: This consumer has
    already been closed." (with that getter's name), where Java's message is
    "This consumer has already been closed." alone; the waiting calls reject
    with Java's message;
  - a negative timeout rejects with `IllegalArgumentError` "Timeout must not
    be negative", where Java's `poll()`, `commitSync()` and `position()` say
    "Invalid negative timeout <ms>" and its other calls wait without a time
    limit, and a negative `CloseOptions` timeout is read as zero, where Java's
    `close()` throws.

## Security

`security.protocol` takes `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`
(`SecurityProtocol`). The SSL keys are Java's (`SslConfigs`); stores are PEM,
as files (`ssl.truststore.location`, and for mTLS `ssl.keystore.location`, one
file holding the client certificate chain and its private key) or inline
(`ssl.truststore.certificates`, `ssl.keystore.certificate.chain` with
`ssl.keystore.key`). SASL credentials go in `sasl.jaas.config`, the only way to
give them:

<!-- snippet: fragment -->
```js
const producer = new KafkaProducer({
  configs: {
    'bootstrap.servers': 'broker:9093',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.jaas.config':
      'org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="secret";',
    'ssl.truststore.location': '/etc/kafka/ca.pem',
  },
});
```

Limitations: of the SASL mechanisms, only `PLAIN` is supported (any other,
Java's `GSSAPI` default included, fails the configuration with a
`ConfigError`), so `sasl.mechanism` must be set under `SASL_*`. Keys and
certificates must be PEM (no JKS or PKCS12), and encrypted private keys are
rejected. `SslConfigs.DEFAULT_SSL_KEYSTORE_TYPE` / `DEFAULT_SSL_TRUSTSTORE_TYPE`
are Java's `JKS`; the client's own default is `PEM`. A password-type value of
the wrong JavaScript type is reported without its value.

## Errors

The error classes are Java's, `Exception` read as `Error`, with Java's
`extends` chain: `SaslAuthenticationError extends AuthenticationError extends
ApiError extends KafkaError extends Error`, `NotLeaderOrFollowerError` is a
`RetriableError`, and so on (`common/errors/`, generated from the Java
sources). Every error the client reports is an instance of the class of its
Java exception, so `instanceof` tells them apart, `name` (the class name) being
the fallback; an error has no other public field than `name`, `message` (Java's
`getMessage()`) and `cause` (Java's `getCause()`, `Error`'s `cause`). Use
`instanceof` (or `name`), not `err.code` or `err.retriable`: a retriable error
is an `instanceof RetriableError`, a broker error an `instanceof ApiError`.

<!-- snippet: fragment -->
```js
const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { RetriableError } = require('@confluentinc/kafka-javascript/common/errors');

try {
  await (await producer.send(record)).get();
} catch (err) {
  // send() rejects with the error itself; get() with an ExecutionError, the
  // delivery error being its cause, as Java's Future.get() throws.
  const e = err instanceof ExecutionError ? err.cause : err;
  if (e instanceof RetriableError) { /* retry */ } else throw err;
}
```

There are two `TimeoutError` classes: the root package's, Java's
`java.util.concurrent.TimeoutException`, which a timed `future.get(timeout)`
rejects with when the wait elapses, and `common/errors`' Kafka
`TimeoutError`, which a delivery or `max.block.ms` timeout fails a record
with (the `cause` of `get()`'s `ExecutionError`, and the callback's
`exception`). Neither is the `DOMException` that `AbortSignal.timeout()`
throws.

A Rust panic that the core catches reaches the caller unchanged, as the
error of the call it happened in: close that client and create a new one.

An error the client has nowhere else to report (a failed report to the core,
an error freeing a native object) goes to `process.emitWarning`.

Java's built-in exceptions (`IllegalStateError`, `IllegalArgumentError`, ...)
are at the package root and, as in Java, are not `KafkaError`s: `send()` on
a closed producer rejects with an `IllegalStateError`.
`IllegalArgumentError` and `IndexOutOfBoundsError` extend JavaScript's
`RangeError`, `CancellationError` extends `IllegalStateError`, as Java's
`CancellationException` extends `IllegalStateException`, and the others
`Error`.

The constructors are Java's forms with a message and a cause, by name or, for
a form with one parameter, the value on its own: `new KafkaError('boom')`,
`new KafkaError({ message: 'boom', cause })`, `new KafkaError(cause)` (whose
message is the cause's `String()`, as Java's is `cause.toString()`) and
`new KafkaError()`. A second argument (the ES2022 `new Error(message,
{ cause })`) throws an `IllegalArgumentError` pointing to
`new KafkaError({ message, cause })`. A class takes only its own Java forms
(`TopicAuthorizationError` has no `(message, cause)` one, so
`new TopicAuthorizationError({ message, cause })` throws
`IllegalArgumentError`); Java's abstract bases (`RetriableError`, ...) throw
`TypeError` when constructed.

Java's constructors that take a payload are there too, Java's other
parameters by their Java names beside `message` and `cause`, always by name:
`new TopicAuthorizationError({ unauthorizedTopics: ['orders'] })` (whose
message is Java's "Not authorized to access topics: [orders]"),
`new RecordTooLargeError({ message, recordTooLargePartitions })`. The payload
is read through Java's getters, methods over private fields:
`err.unauthorizedTopics()` (a `Set` of strings), `err.recordTooLargePartitions()`
(a `TopicPartitionMap<bigint>`, or `null`), `err.groupId()`,
`err.throttleTimeMs()`, the consumer's `err.partitions()` (a
`TopicPartitionSet`), each returning a new collection the caller may change.
An error the core reports carries its payload: an invalid topic's
`InvalidTopicError` lists it in `invalidTopics()`. A `Map<TopicPartition, Long>`
is taken as a `TopicPartitionMap` only (a `Map` keys by identity and is
refused, with a hint), a `long` as a bigint or a whole number.
`RecordDeserializationError` has Java's whole payload
(`err.origin()`, a `RecordDeserializationError.DeserializationExceptionOrigin`,
`err.timestampType()`, a `TimestampType` from `common/record`,
`err.keyBuffer()` a `Buffer` or `null`, ...), and `LogTruncationError`'s
`divergentOffsets()` is a `TopicPartitionMap` of `OffsetAndMetadata`
(`consumer`). `QuotaViolationError`'s `metric()` is a `KafkaMetric` with the
metric's name and the error's value. A payload field the core's C API cannot
give keeps its default in an error the core reports, a deviation from Java's:
`CorrelationIdMismatchError`'s ids are `-1`, until it has a view of the
class. The
configuration is checked by the client's core, which throws a `ConfigError`
with Java's message naming the key (`{ 'linger.ms': true }` fails with "Not a
number of type LONG"); a `key.serializer` or `value.serializer` that is no
synchronous function `({ configs, isKey }) => serializer` throws a
`ConfigError` from the client, saying what to pass. Any other value
of the wrong JavaScript type throws a `TypeError`, and so does a topic, header key or config key or value holding a
null byte (`"topic must be a string without null bytes"`), which C would read
as the end of the string; keys, values and header values are bytes and may
hold any. The core's error for a null mandatory argument (`LOCAL_NULL_POINTER`,
Java's `NullPointerException`) is a `TypeError` as well, as in the Python
client; the client checks its arguments first, so it is not expected.

See `CLAUDE.md` for the binding's rules.
