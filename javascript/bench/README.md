# JavaScript performance harnesses

| File | Measures |
|---|---|
| `producer_performance_test.js` | The producer: throughput, the latency from a send to its acknowledgement, CPU and RSS |
| `consumer_performance_test.js` | The consumer: throughput and end-to-end latency of a load Kafka's `kafka-producer-perf-test.sh` produces, or throughput on a topic filled beforehand |
| `transactional_producer_performance_test.js` | Transactions: `TXN_MODE=produce`, or `eos` (consume, produce, send the offsets, commit) |
| `performance_common.js` | What the three share: the settings, the message shape, the histograms, `metrics.jsonl` and `results.json` |
| `backends/` | One module per client: `rust.js`, `librdkafka.js`, `librdkafka_callback.js`, `kafkajs.js`, and the accumulator KafkaJS gets (`kafkajs_accumulator.js`) |
| `baseline/package.json` | The two baseline clients and KafkaJS's codecs, pinned |
| `test/` | Their tests, with no broker: `make -C javascript test-bench` |

`CLIENT_VERSION` picks the client, one per process:

| `CLIENT_VERSION` | Client | `client` in `results.json` |
|---|---|---|
| `3` (default) | This repository's client, on the Rust core (`make -C javascript build`) | `javascript-rust` |
| `2` | `@confluentinc/kafka-javascript` 1.x on librdkafka, through its KafkaJS API | `javascript-librdkafka` |
| `2-callback` | The same package through its callback-based API ([below](#the-callback-api)) | `javascript-librdkafka-callback` |
| `kafkajs` | KafkaJS 2.x | `javascript-kafkajs` |

The consumer and transactional harnesses add `-consumer` and `-txn` to the name. The harnesses keep the contract of
the Rust, C, Java, Python and .NET harnesses: the same environment variables, message shape, warmup, pacing and
`results.json` and `metrics.jsonl` keys (`python/test/performance/`). The tests in `test/` check the keys against
the Python sources.

The baselines are installed apart from the client under test, whose npm name the 1.x client has:

```sh
cd javascript/bench/baseline && CXXFLAGS=-std=gnu++20 npm install --no-package-lock
```

`LIBRDKAFKA_JS_DIR` points at a built confluent-kafka-javascript checkout instead.

Run the harnesses on Node 22, for KafkaJS's zstd codec, `@kafkajs/zstd`. Its addon, `cppzst`, pins C++11 on Linux, too
old for the headers of Node 22 and later; the flag above overrides it. On Node 24 it also crashes while it compresses:
it miscounts the memory it reports to V8, and that V8 aborts the process when the count goes below zero
(`Check failed: static_cast<int64_t>(amount_before) >= -delta`). Node 22's V8 does not check.

## Run them through `cargo xtask perf-cloud`

The `javascript` group has four arms: `javascript-rust`, `javascript-librdkafka`, `javascript-librdkafka-callback` and
`javascript-kafkajs`. The report compares the first with each of the others that ran. From `rust/`:

```sh
cargo xtask perf-cloud build --group javascript
cargo xtask perf-cloud check --group javascript --batch javascript-producer-1
```

`build` builds the Rust client's C library as the npm package ships it (`release-cdylib`), links it statically into
the addon, compiles the TypeScript, and installs the baselines. The driver runs `node <harness>` (`$NODE` overrides
`node`) with `CLIENT_VERSION` set per arm. It removes inherited `NODE_OPTIONS`, `NODE_PATH` and
`UV_THREADPOOL_SIZE`, and the logging switches that would slow one client alone (`NODE_DEBUG`, `KAFKAJS_LOG_LEVEL`,
`KAFKAJS_DEBUG_PROTOCOL_BUFFERS`, `KAFKAJS_DEBUG_EXTENDED_PROTOCOL_BUFFERS`). The tests and batches are in
`tools/perf-cloud/`.

## Fairness

A test sets the same settings for every client, in each client's own keys. Where a client has no such setting, it
gets the closest equivalent, listed here. Unset settings keep each client's default. What these sections say of
`javascript-librdkafka` holds for `javascript-librdkafka-callback` too, except the calls, which have a
[section of their own](#the-callback-api).

### Producer

| Setting | `javascript-rust` | `javascript-librdkafka` | `javascript-kafkajs` |
|---|---|---|---|
| `linger.ms`, `batch.size` | its own | its own | the accumulator's |
| `max.request.size` | its own | `message.max.bytes` | the most a drain sends to one broker |
| `buffer.memory` (32 MiB) | its own | `queue.buffering.max.kbytes` (no message cap), and the bound on records sent and not completed | the accumulator's |
| `buffer.memory.allocation.strategy` (`full`; the keyed test `incremental`) | its own | none: librdkafka reserves no batch | the accumulator's |
| `max.in.flight.requests.per.connection` | its default, 5 | librdkafka's default, as the Python and .NET librdkafka arms | 5 drains per broker, KafkaJS's `maxInFlightRequests` 5 |
| partitioner | the client's (CRC-32, sticky null keys) | `consistent_random`, librdkafka's default | murmur2 for keys, sticky null keys switched as KIP-794 does |
| retries | client default | librdkafka's default | 120 retries from 100 ms to 1 s, about Java's two minutes |
| compression | its own | its own | `kafkajs-snappy`, `kafkajs-lz4` and `@kafkajs/zstd` at level 3 (gzip is built in) |
| a record's send | `await send({ record, callback })`, which resolves at the hand-over | one `send({ topic, messages: [record] })`, not awaited | appended to the accumulator |

- **The KafkaJS accumulator.** KafkaJS sends what `send()` is given at once and has no `linger.ms`, `batch.size`,
  `buffer.memory` or `max.request.size`. The harness puts Java's accumulator in front of it: per-partition
  batches, ready on `batch.size` or `linger.ms`, and `buffer.memory` reserved per batch as Java's `BufferPool` does
  (`full`, or `incremental`'s 16 KiB chunks). As Java's sender drains each ready broker, the harness sends each
  ready leader its own `send()` of at most `max.request.size`, with the first batch of each of the leader's
  partitions, ready or not, round-robin, and at most 5 in flight per leader. KafkaJS's `send()` resolves when the
  broker answers, so a slow broker holds only its own drains.
- **KafkaJS with `acks=0`** resolves `send()` as soon as it writes the request, and Node holds what the socket
  cannot take yet, without bound: an accumulator freeing the memory then would count records still in Node's
  buffer as sent, and RSS grew by 700 MiB in 40 s. Java completes an `acks=0` send once its bytes are written to
  the socket. So the harness completes a KafkaJS `acks=0` drain once its broker's sockets have written it (it
  builds them through KafkaJS's `socketFactory` option, as KafkaJS's default does), and `buffer.memory` bounds it
  as it bounds Java's. If the connection closes first, the bytes Node still held are lost, though KafkaJS reported
  them as sent: the drain's records then fail, and so does the run.
- **KafkaJS groups a `send()`'s messages per partition** by copying the partition's array for each message, so
  its cost per record grows with the records one `send()` carries for a partition: about 0.5 µs at 1,000 (a 1 MiB
  batch of 1 KiB records) against 0.2 µs at 100, on an Apple M-series laptop. The batches are the ones Java's
  producer would build, and a KafkaJS app sending batches of that size pays the same.
- **confluent-kafka-js's delivery reports.** librdkafka's queue limit covers a record until its delivery report
  leaves librdkafka. The report then waits in the client's C++ dispatcher, an unbounded queue that the event loop
  drains 100 at a time. At a high rate the reports outpace the event loop and pile up: run unbounded, RSS grew to
  8.7 GB and latency to minutes. The harness bounds the bytes sent and not completed at `buffer.memory`, as
  Java's `send()` blocks on it, and resumes once a batch's worth is free. `results.json` counts the waits
  (`buffer_memory_waits`).
- **The older clients get turns of the event loop while the harness sends.** Their acknowledgements run there, and so
  does KafkaJS's network I/O, and the harness's loop sends without waiting. confluent-kafka-js hands over at most 100
  delivery reports a turn, so it gets a turn every 50 sends. With a turn every 1,000 the reports piled up until
  `buffer.memory` was full, and the latency was the pile's: 95 ms on average against three local brokers, with 1 KiB
  records and no rate limit. With a turn every 100, the reports that a pause of the loop left behind never drained:
  after a pause of 300 ms the latency stayed at 30 ms, where with a turn every 50 it was back at 8 ms within 2 s.
  KafkaJS has no such limit. It gets a turn every 100 sends, 16 ms on average against 28 ms at 1,000. This client
  needs no turn from the loop: its `send()` runs the delivery callbacks itself every 64 sends.
- **Inside a transaction only KafkaJS gets those turns.** Its full batches wait for them, where the other two clients
  send theirs from their own threads while the loop fills the next: with 10,000 records a transaction it is 12% faster
  with them. confluent-kafka-js is 10% slower with them when 16 producers share the loop, so its transactions keep the
  loop until their last record.
- **confluent-kafka-js's KafkaJS API without a `kafkaJS` block.** With one, the API forces the `murmur2_random`
  partitioner and 5 retries. The harness passes librdkafka's keys at the top of the configuration instead, so the
  client runs on librdkafka's defaults, as the other librdkafka arms do. A record its queue refuses (`Local: Queue
  full`) is sent again after 1 ms and counted (`queue_full_retries`).
- **The keyed test runs on `incremental`** (`producer-max-1kb-200p-key100b-incremental`). Under `full`, the default
  of this client and of Java's, each open batch reserves the whole 1 MiB `batch.size`, so 32 MiB of `buffer.memory`
  holds 32 open batches while 100-byte keys spread the records over 200 partitions. Sends then wait for memory:
  locally this client sent 6,504 records a second and KafkaJS 6,685, against librdkafka's 225,808. Under
  `incremental` (KIP-1332) this client and the KafkaJS accumulator take 16 KiB chunks as a batch grows, and
  librdkafka, which reserves no batch, runs as before: locally 179,312, 112,301 and 215,091 records a second.
  `producer-max-1kb-200p-key100b`, on `full`, stays in the group as the control. Until the core has the fix for
  KAFKA-21470, this client fails the few records whose append has to start over (6 of 21.7 million locally), so its
  run of the test fails and the report shows its numbers without a Δ.
- **KafkaJS's codecs are the ones its users install.** KafkaJS builds in gzip only, and the harness registers the
  packages its documentation names: `kafkajs-snappy`, `kafkajs-lz4` and `@kafkajs/zstd`. `kafkajs-lz4` is pinned at
  1.2.1, its last stable version. npm's default, 2.0.0-beta.0, does not load on Node 22, and where it does load it
  runs out of its WebAssembly memory after about a million batches, two minutes of the lz4 consumer test.
- **Where each client compresses.** KafkaJS's gzip (Node's `zlib`) and zstd (`@kafkajs/zstd`) run on libuv's thread
  pool, 4 threads, so its batches compress in parallel; its snappy (`snappyjs`) and lz4 (`lz4`) run on the
  JavaScript thread. librdkafka compresses on the thread of the broker a batch goes to, so against a
  single broker it has one thread for it. Against one local broker, KafkaJS's gzip outran both other clients.
- **Every record sent must complete.** When a record's completion never comes, the Rust, Python and C harnesses fail
  a run with a message target, but let a timed one pass, such as the unbounded tests, with a rate that leaves the
  record out. This one fails both.
- **Nagle.** Each client keeps its default: off in this client and librdkafka, on in KafkaJS.
- **The new client's callback** is a block that returns nothing: the client awaits a returned value as a Promise,
  which costs throughput.

### Consumer

| Setting | `javascript-rust` | `javascript-librdkafka` | `javascript-kafkajs` |
|---|---|---|---|
| group protocol | `consumer` (KIP-848) | `consumer` | classic (KafkaJS has no KIP-848) |
| read loop | `poll()` | `run({ eachBatch })`, `eachMessage` with `LIBRDKAFKA_BATCH=0` | `run({ eachBatch })` |
| records a read | `max.poll.records` (500) | `js.consumer.max.batch.size`, `MAX_POLL_RECORDS` (500), or `LIBRDKAFKA_BATCH` | one partition's fetch |
| `fetch.max.wait.ms` | its default, 500 | librdkafka's, 500 | `maxWaitTimeInMs` 500 (KafkaJS's default is 5,000) |
| `fetch.max.bytes` | its default, 50 MiB | librdkafka's, 50 MiB | `maxBytes` 50 MiB (KafkaJS's default is 10 MiB) |
| offset commits | auto-commit every 5 s | auto-commit every 5 s | the harness commits every 5 s |
| retries | client default | librdkafka's default | 120, as the producer's (KafkaJS's consumer default is 5) |
| start | `latest` | `latest` | `fromBeginning: false` |
| start on a prefilled topic | `earliest` | `earliest` | `fromBeginning: true` |

- **confluent-kafka-js** hands `eachBatch` 32 records by default. The harness sets `js.consumer.max.batch.size` to
  the most a Java poll returns. Its fetch settings take librdkafka's names, since the API's `maxBytes` sets the
  per-partition limit. Its reads end once 1 ms passes without a record, so under a steady load from many brokers the
  records wait in the read: that latency is the client's own.
- **KafkaJS** commits the offsets after every batch, awaited, when `autoCommit` is on. Java's consumer commits in
  the background every 5 s, so the harness turns `autoCommit` off and commits the positions read every 5 s, off
  the read path (`offset_commits` in `results.json`).
- **KafkaJS reports a failure after `run()` only through its `CRASH` event.** The harness fails the run when
  KafkaJS does not restart the consumer.
- **A KafkaJS consumer that joins its group again**, after a restart or a session it lost, reads on from its last
  commit, up to 5 s back. The harness measures each record once, the first time it is read, so what is read again
  adds nothing to the throughput or the latency; the time the consumer was away stays in both. `results.json` counts
  the joins after the first (`consumer_rejoins`), the restarts among them (`consumer_restarts`) and those records
  (`records_read_again`), and the report's Status reads `passed (1 rejoin)`.
- **KafkaJS decompresses only gzip by itself.** Both KafkaJS consumers register the snappy, lz4 and zstd codecs,
  since the load's compression is the test's.
- **The latency clock** is read once per poll for this client, as in Python, and once per `eachBatch` for the
  other two (per record with `eachMessage`). A batch is one partition's share of a fetch, so a later share's
  latency includes the harness's counting of the earlier ones, a few microseconds.
- CRC checks and isolation keep each client's default, as in the other groups.

#### A prefilled topic

A live load gives a fetch only the records produced since the last one. `consumer-prefilled-1kb-200p` measures the
other case, a client catching up on records that are already there. It is `consumer-max-1kb-200p` on a topic filled
before the client starts, and nothing else differs: the settings above, the warmup and the measured time, the
harness's own work per record, and the producer the records come from, so they lie in the same batches.
`consumer-prefilled-256b-200p`, the one the batch `consume-prefilled-records` runs, is the same with 256-byte values
and four times the records, so the topic holds as many bytes.

- **The driver fills each client's topic** with `PREFILLED_RECORDS` records and passes the end offset of every
  partition in `PREFILLED_END_OFFSETS`. The harness then measures at once: there is no live edge to settle to.
- **A client that reaches a partition's end starts it over**, with its own `seek()`, so a topic lasts for any measured
  time. On a topic so small that a round took 3 to 4 seconds, that cost this client and KafkaJS about 5%. The
  librdkafka client also commits on a `seek()`, but its rate varies by a quarter from run to run on any topic, as it
  pauses for a second whenever its queue is full, and no cost showed. The tests' 61 GB take over 100 s a round at the
  5 Gbit/s an m8i.4xlarge gets, so there the restarts cost well under 1%. Keep a round that long in a new test.
- **There is no latency.** It would be the records' age, so `results.json` has `prefilled_records` in its place, and
  the report leaves those rows out.

### Transactions

| | `javascript-rust` | `javascript-librdkafka` | `javascript-kafkajs` |
|---|---|---|---|
| calls | `initTransactions`, `beginTransaction`, `send`, `sendOffsetsToTransaction`, `commitTransaction`, `abortTransaction` | `connect` (initializes), `transaction`, `send`, `sendOffsets`, `commit`, `abort` | `transaction`, `send`, `sendOffsets`, `commit`, `abort` |
| batching | the client's | librdkafka's | the accumulator, flushed before each commit and abort, one drain per broker at a time |
| EOS consumer | KIP-848, `read_committed` | KIP-848, `read_committed` | classic, `readUncommitted: false` |

A commit, abort or send-offsets call that fails with a retriable error is made again, up to 3 times, as the Rust, C
and .NET harnesses do. The librdkafka client's two APIs differ in
[what they call retriable](#the-callback-api). An abort an error forces, rather than `ABORT_RATE`, fails the run. Some
differences belong to the clients and show in their numbers:

- **A commit's clock runs until the outcome of every record is known.** This client's `commitTransaction()` returns
  with all of them, as Java's does, and KafkaJS has them from its responses. confluent-kafka-js hands its delivery
  reports over after `commit()` has resolved, at most 100 per turn of the event loop, so its commit and record
  latencies include that wait. The run prints its average, and how busy the event loop was.
- **librdkafka's commit waits for `linger.ms`.** Against a local broker, a transaction of 100 records took about
  12 ms to commit with `linger.ms` 5 and about 4 ms with `linger.ms` 0; this client's took about 1 ms.
- **A KafkaJS abort sends the transaction's records first.** KafkaJS has no accumulator: an app's records go out
  with `send()`, before it can abort. The harness flushes the accumulator before an abort for the same reason, so
  KafkaJS's abort costs the produce requests, `AddPartitionsToTxn` and EndTxn. Java's producer, as this client,
  drops the batches it has not sent and sends EndTxn.
- **KafkaJS's next transaction can find the coordinator still writing the last one's markers.** The broker then
  refuses `AddPartitionsToTxn` with `CONCURRENT_TRANSACTIONS`, and KafkaJS logs it and retries after its backoff.
  KafkaJS does not retry `AddOffsetsToTxn`, so in an `eos` test the harness makes `sendOffsets` again after the same
  backoff, 100 ms growing to 1 s.
  On a broker with transactions v2 (KIP-890), this client, as Java's, adds the partitions with its produce
  requests and sends no `AddPartitionsToTxn`.
- **KafkaJS's idempotent producer sends one request per broker at a time.**
- **confluent-kafka-js flushes before an abort.** An abort right after the sends can come while the coordinator still
  refuses the transaction's `AddPartitionsToTxn`. librdkafka then ends a transaction the coordinator has not opened,
  and the `INVALID_TXN_STATE` it answers is fatal. So, like KafkaJS's, its abort costs the produce requests.
- **In an `eos` test, confluent-kafka-js flushes before each control call**, as the Python librdkafka harness does:
  an abort that purges records already given sequence numbers leaves the next transaction out of sequence.

### The callback API

`@confluentinc/kafka-javascript` 1.x has two APIs. Its README tells new users to take the promisified one, which is
KafkaJS's, and the `javascript-librdkafka` arm measures that. The other is the callback-based API node-rdkafka has, for
those who come from there. The first is a layer on top of the second, so the `javascript-librdkafka-callback` arm shows
what librdkafka does in Node.js without that layer. Both arms run on the same librdkafka settings and the same bound on
the records in flight. The KafkaJS API adds four settings of its own to a consumer, none of which changes its speed: it
stores the offsets itself, allows 10 minutes between polls instead of 5, and has a rebalance and a commit callback.

| | How the arm calls it |
|---|---|
| a record's send | `produce(topic, null, value, key, null, opaque)`; its completion is the opaque, which the `delivery-report` event brings back |
| delivery reports | polled on librdkafka's background thread (`setPollInBackground(true)`), as the package's documentation advises for high throughput and as its KafkaJS API does |
| reading, up to 100,000 records/s | flowing mode: `consume(cb)`, one record a call |
| reading, above that and unbounded | batches: `consume(500, cb)`, the next one when one is handled |
| the latency clock | read once a call: per record when it flows, per batch when it does not |
| transactions | `initTransactions`, `beginTransaction`, `sendOffsetsToTransaction`, `commitTransaction`, `abortTransaction`, with their default limit of 5 s, which the KafkaJS API uses too |
| EOS consumer | one `consume(RECORDS_PER_TRANSACTION, cb)` a poll |

- **Why it reads in two ways.** Flowing mode is the API's first mode and the quicker one: on a laptop, 1 KiB records at
  100,000 a second reached the harness 2 ms after they were produced (p50), against 5 ms in batches of 500. But it puts
  every record librdkafka has in a queue in front of the event loop, without a bound. A load the event loop cannot take
  fills the memory with it. Batches wait for the event loop, so they do not. At a low rate they are slow, because a read
  waits up to a second for each record it still lacks: at 500 records a second the p50 was 486 ms, against 4 ms in
  flowing mode. The driver picks the mode by the test's rate. A test's `LIBRDKAFKA_BATCH` (0 flows, N reads batches
  of N) or `MAX_POLL_RECORDS` overrides it, and by hand `POLL_SINGLE=True` flows.
- **A flowing run fails at 8 GiB of memory** (RSS), before the machine it shares with the driver and the load runs out.
  The error says how many records a second the event loop took until then.
- **Errors.** A connect that fails is tried again on a fresh client, up to six times in all, and a read that fails is
  logged and made again, as the KafkaJS API does both itself. In flowing mode the package does not report an error of a
  read: its thread ends, and no record comes any more. The harness fails a consumer run, of any client, whose records
  stop for two minutes. librdkafka's own log lines go to the run's log.
- **A call without an answer.** When a connection breaks at the wrong moment, librdkafka's `sendOffsetsToTransaction()`
  can stay in its call for good, whatever its time limit, through either API. The arm fails the run once a call is 30 s
  past its limit, so the driver can repeat it.
- **A commit that takes over 5 s** ends with a timeout the callback API marks as retriable, so the harness makes it
  again. The KafkaJS API's timeout does not carry that mark: there the harness aborts, and the run fails.
- **A burst of records can take it longer.** The harness sends a fixed rate in bursts of 100 ms, and a transaction's
  records in one go. The callback API takes a burst in about half the time the KafkaJS API needs, and librdkafka gives
  what comes within 10 ms (`sticky.partitioning.linger.ms`, twice `linger.ms`) to one partition. The burst then lands on
  fewer brokers and waits longer on each connection. The arm keeps librdkafka's default, as every librdkafka arm does.
  On a laptop, with 24 local brokers:

  | | Callback API | KafkaJS API | Callback API, that setting at 2 |
  |---|---|---|---|
  | 100,000 records/s, p50 | 89 ms | 50 ms | 25 ms |
  | transactions of 10,000 records, one producer | 2.9/s | 4.5/s | 7.0/s |

- **Sixteen transactional producers share four threads.** The transactional calls wait in Node's thread pool, which has
  four by default. On a laptop, with the event loop slowed to a cloud machine's speed, 16 producers with 1,000 records a
  transaction made 186 transactions a second, and 244 with `UV_THREADPOOL_SIZE=32`. The KafkaJS API made 136 and 138.
  The driver leaves the pool at Node's default for every client.
- **Closing a flowing consumer** pauses it first and waits until its queue is empty. A `disconnect()` with records in
  the queue never answers: the package drops them without freeing them, and librdkafka waits for them.

## Run them by hand

Against a broker at `localhost:9092`, from `javascript/`:

```sh
make build
CLIENT_VERSION=3 TOPIC_NAME=perf PARTITIONS=36 VALUE_SIZE=1024 LIMIT_RPS=0 node bench/producer_performance_test.js
CLIENT_VERSION=kafkajs KAFKA_BIN=~/kafka/bin TOPIC_NAME=perf-c PARTITIONS=36 THROUGHPUT=50000 \
  node bench/consumer_performance_test.js
CLIENT_VERSION=2 TXN_MODE=eos SOURCE_TOPIC=perf-src KAFKA_BIN=~/kafka/bin TOPIC_NAME=perf-t LIMIT_RPS=10000 \
  RECORDS_PER_TRANSACTION=1000 node bench/transactional_producer_performance_test.js
```

To read a topic you filled yourself, give the end offset of each partition in partition order, as
`kafka-get-offsets.sh` prints them:

```sh
CLIENT_VERSION=3 TOPIC_NAME=perf-full PARTITIONS=3 CREATE_TOPIC=False USE_DEFAULTS=True VALUE_SIZE=1024 \
  PREFILLED_END_OFFSETS=1000123,998711,1001166 node bench/consumer_performance_test.js
```

`CREATE_TOPIC` (default `True`) deletes and re-creates the topic first, with the librdkafka client's admin. A
consumer run starts its own load with `KAFKA_BIN` (`THROUGHPUT` records/s); an `eos` run fills `SOURCE_TOPIC`
with it first. Each run writes `results.json` (`RESULTS_FILE`) and a `metrics.jsonl` line per second
(`METRICS_FILE`).
