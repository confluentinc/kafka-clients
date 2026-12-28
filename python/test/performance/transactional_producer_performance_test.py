# Copyright 2026 Confluent Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Transactional producer performance test (Python).

Sibling of ``producer_performance_test.py``, driving the transactional producer
API. It shares the configuration contract, message shape, warmup/measured/
cooldown scaffolding, rate pacing (at the transaction boundary), CPU/RSS
aggregation and the ``metrics.jsonl`` / ``results.json`` schema of the sibling
transactional producer performance tests
(``rust/tests/performance/transactional_producer_perf_test.rs``,
``c/tests/transactional_producer_perf_test.c`` and
``tools/java-perf-test/.../TransactionalProducerPerformanceTest.java``) so
results are comparable across implementations, plus the transaction-specific
schema additions (``committed_transactions`` / ``aborted_transactions`` /
``aborted_records`` / ``error_aborted_transactions`` / ``transactions_per_s`` /
``commit_latency_ms`` /
``abort_latency_ms``, and the ``transactions`` / ``commit_latency`` /
``abort_latency`` metrics.jsonl buckets). ``aborted_transactions`` counts every
abort; ``error_aborted_transactions`` the ones an error forced (a produce
rejected inside a transaction, a failed ``send_offsets_to_transaction`` or
commit) rather than ``ABORT_RATE``, and any of those fails the run, as in the
Java harness.

Backends (``CLIENT_VERSION`` env, matching the base harness):
  * ``v3`` (default) = the Python Rust binding ``producer.KafkaProducer``;
  * ``v2`` = ``confluent_kafka.Producer`` (librdkafka baseline).

Two modes (``TXN_MODE`` env):
  * ``produce`` (default) — per producer worker: ``begin`` -> produce
    ``RECORDS_PER_TRANSACTION`` -> ``commit``/``abort`` per the deterministic
    (Bresenham) ``ABORT_RATE`` spread. ``NUM_TRANSACTIONAL_PRODUCERS`` worker
    threads run concurrently.
  * ``eos`` — a read-process-write (exactly-once) pipeline: each worker's
    consumer polls ``SOURCE_TOPIC`` -> ``begin`` -> produce transformed
    (identity/echo) records to ``TOPIC_NAME`` -> ``send_offsets_to_transaction``
    (last-consumed-offset + 1 per partition, with the consumer group metadata)
    -> ``commit``/``abort``. An empty poll is skipped (no empty transaction).
    With a message target (``NUM_MESSAGES`` / ``LIMIT_RPS``) the bound is the
    TOTAL number of source records processed across all producers (one shared
    counter); if no producer makes progress for ``EOS_IDLE_TIMEOUT_SECONDS``
    while that counter is below the target, the workers stop and the run
    fails. Without a target the run is bounded by
    ``TEST_DURATION_SECONDS``.

A run with a message target (either mode) also stops, at a transaction boundary,
once its measured time reaches ``TEST_DURATION_SECONDS`` + 10 s; it then prints a
``capped:`` line and is not failed for the records it did not send (the
driver's report flags a client that held less than 95% of the target rate).
With ``LIMIT_RPS`` each producer paces at the transaction boundary only: before
``begin`` it sleeps until ``measured start + its records sent / its rate``, never
inside an open transaction.

Latency definitions (both modes, matching the native harnesses), stamped with
``time.perf_counter_ns()`` (monotonic): percentiles from 1 ms floor buckets,
min/avg/max exact:
  * per-record latency = a record's produce -> the moment its transaction's
    commit completes (committed transactions only);
  * per-transaction commit latency = ``begin`` -> ``commit`` completes
    (committed only);
  * per-transaction abort latency = ``begin`` -> ``abort`` completes
    (deterministic-abort path only; symmetric with commit latency). Emitted as
    ``abort_latency_ms`` in results.json and an ``abort_latency`` bucket per
    metrics.jsonl window.

EOS source seeding: the EOS pipeline's throughput ceiling is
``min(source-produce-rate, txn-process-rate)``, so ``SOURCE_TOPIC`` must hold
enough records for the whole measured window or the consumer starves and txn
throughput is understated. The CANONICAL mechanism — identical across all four
transactional harnesses (Rust / librdkafka-C / Java / Python) — is to spawn
Kafka's standard ``kafka-producer-perf-test.sh`` (a plain Java producer) from
``$KAFKA_BIN`` BEFORE the measured interval, exactly as the consumer perf tests
seed their input load (``python/test/performance/consumer_performance_test.py``
``spawn_producer``, ``rust/consumer-perf/src/main.rs``). It runs at peak
(``--throughput -1``) by default with ``--num-records`` sized to cover the window
(``SEED_COUNT`` / ``SEED_THROUGHPUT`` override), forwarding SASL through a
``--producer.config`` properties file. Seed-then-run: the harness waits for the
seeder to finish. When ``KAFKA_BIN`` is unset the source is assumed externally
pre-populated (this Python harness has no in-suite eos seeding; its pytest smoke
runs produce mode). The consumer
never hangs on an under-fed source: the poll is bounded (``EOS_POLL_TIMEOUT_MS``)
and an empty poll is skipped rather than opening an empty transaction, with a
one-time "source starved" warning.

KIP-848: ALL consumers across the transactional perf harnesses
run on the KIP-848 consumer group protocol, uniformly across Rust / librdkafka-C
/ Java / Python. Both the python-rust (KIP-848-only) and the python-librdkafka
EOS consumers set ``group.protocol=consumer``. This requires a KIP-848-capable
broker (Kafka 4.x) and, for the librdkafka backend, a KIP-848-capable client
(librdkafka >= 2.5).

Two ways to run:
  * As part of the pytest perf suite (short, asserted, Kafka test server):
    ``python -m pytest test/performance/transactional_producer_performance_test.py``
  * As an env-driven benchmark (long runs, external broker):
    ``python transactional_producer_performance_test.py`` (set env vars first),
    or via the ``make -C python transactional-producer-perf-test`` target.
"""

import asyncio
import datetime
import gc
import json
import math
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from threading import Lock, Thread

from performance_common import (Bucket, LatencyBucket, Metrics, MAX_LATENCY_MS,
                                latency_bucket, percentile_from_hist,
                                recreate_topic)

# --------------------------------------------------------------------------
# Configuration (env), mirroring producer_performance_test.py plus the
# transaction-specific knobs.
# --------------------------------------------------------------------------
terminating = False

topic_name = os.getenv("TOPIC_NAME", "test-topic")
key_size = int(os.getenv("KEY_SIZE", "0"))
value_size = int(os.getenv("VALUE_SIZE", "2048"))
# Computed AFTER the KEY_SIZE/VALUE_SIZE env overrides (same as the base
# harness): message_size feeds the bytes-per-message metrics and MiB/s summary.
message_size = key_size + value_size

v2 = os.getenv("CLIENT_VERSION", "3") == "2"
# ASYNC=True drives the async transaction API (v3 AsyncKafkaProducer /
# v2 confluent_kafka.aio.AIOProducer) with awaited control ops + async sends,
# exercising the async drain-before-control-ops path. Default False = sync.
run_async = os.getenv("ASYNC", "False") == "True"
do_verify = os.getenv("DO_VERIFY", "True") == "True"
use_defaults = os.getenv("USE_DEFAULTS", "False") == "True"
create_topic = os.getenv("CREATE_TOPIC", "True") == "True"
partitions = int(os.getenv("PARTITIONS", "-1"))
warmup_s = int(os.getenv("WARMUP_SECONDS", "120"))
test_duration_s = int(os.getenv("TEST_DURATION_SECONDS", "600"))

limit_rps = os.getenv("LIMIT_RPS", None)
if limit_rps is not None:
    limit_rps = int(limit_rps)
    # LIMIT_RPS <= 0 means unbounded (max rate), matching the Rust/C/Java tests.
    if limit_rps <= 0:
        limit_rps = None

num_messages = int(os.getenv("NUM_MESSAGES", "0"))
if limit_rps is not None:
    num_messages = int(limit_rps * test_duration_s)

# p99 per-record latency budget (ms); 0 disables the assertion. Per-record
# latency in transactional produce mode is dominated by transaction-fill time
# (RECORDS_PER_TRANSACTION / rate), so it defaults off — the meaningful
# transactional signal is commit_latency_ms.
p99_limit_ms = int(os.getenv("P99_LIMIT_MS", "0"))
results_file = os.getenv("RESULTS_FILE", "results.json")
# Seconds to keep collecting metrics after the measured interval (cooldown).
POST_TEST_AWAIT_SECONDS = 10
# A counted run (a message target) also stops, at a transaction boundary, once
# its measured time reaches TEST_DURATION_SECONDS + this many seconds.
COUNTED_RUN_CAP_SLACK_S = 10

# --- transaction-specific knobs ---
records_per_transaction = max(1, int(os.getenv("RECORDS_PER_TRANSACTION", "100")))
abort_rate = min(1.0, max(0.0, float(os.getenv("ABORT_RATE", "0.0"))))
num_transactional_producers = max(1, int(os.getenv("NUM_TRANSACTIONAL_PRODUCERS", "1")))
transactional_id = os.getenv("TRANSACTIONAL_ID", "perf-txn")
txn_mode = os.getenv("TXN_MODE", "produce")
eos_mode = txn_mode == "eos"

# --- EOS-mode knobs (TXN_MODE=eos) ---
source_topic = os.getenv("SOURCE_TOPIC", None)
# Consumer group id shared across all producers' consumers, so the coordinator
# divides the source partitions among them (canonical EOS scaling).
group_id = os.getenv("GROUP_ID", f"{transactional_id}-eos-consumer")
# Per-poll timeout (ms): bounds each poll so a run with no source data cannot
# block forever.
EOS_POLL_TIMEOUT_MS = 500
# EOS count mode only: a worker that polls no source records for this many
# consecutive seconds while the shared processed-record counter is still below
# NUM_MESSAGES gives up and fails the run (the source cannot satisfy the target).
EOS_IDLE_TIMEOUT_SECONDS = 30
# Canonical EOS source-topic seeding (same mechanism as the consumer perf tests):
# when KAFKA_BIN is set, self-seed SOURCE_TOPIC before the measured interval by
# spawning Kafka's standard kafka-producer-perf-test.sh (a plain Java producer),
# identical across all four transactional harnesses. Unset => SOURCE_TOPIC is
# assumed externally pre-populated (this harness has no in-suite eos seeding).
kafka_bin = os.getenv("KAFKA_BIN", None)
# Seed producer --throughput (-1 = peak/unbounded; a positive value caps the rate)
# and --num-records (default sized to cover the whole window).
seed_throughput = int(os.getenv("SEED_THROUGHPUT", "-1"))
seed_count_env = os.getenv("SEED_COUNT", None)

version_str = "v2 (confluent-kafka)" if v2 else "v3 (confluent-kafka-rust)"

# Pre-generate the message corpus (shared across producers), like the base test.
GENERATED_MESSAGE_COUNT = 10000


def message_generator(key_sz, value_sz, n=GENERATED_MESSAGE_COUNT, randomness=0.5):
    """Constant prefix + random suffix, no key when key_sz == 0. Mirrors the
    base producer_performance_test.py generator."""
    ret = []
    rand_bytes = int(value_sz * randomness)
    constant_bytes = random.randbytes(value_sz - rand_bytes)
    key_constant_bytes = None
    key_rand_bytes = 0
    if key_sz > 0:
        key_rand_bytes = int(key_sz * randomness)
        key_constant_bytes = random.randbytes(key_sz - key_rand_bytes)
    for _ in range(n):
        key = None
        if key_sz > 0:
            key = key_constant_bytes + random.randbytes(key_rand_bytes)
        value = constant_bytes + random.randbytes(rand_bytes)
        ret.append((key, value))
    return ret


generated_messages = message_generator(key_size, value_size)


# --------------------------------------------------------------------------
# Metrics: performance_common.Metrics + the transaction-specific per-window
# buckets, mirroring Java's TransactionalMetrics. The extra keys are appended
# after the standard ones, so metrics.jsonl stays backward compatible
# (plot_metrics.py ignores unknown fields).
# --------------------------------------------------------------------------
class TransactionalMetrics(Metrics):
    def __init__(self):
        super().__init__()
        self.transactions = Bucket()          # committed transactions this window
        self.commit_latency = LatencyBucket()  # begin -> commit (committed only)
        self.abort_latency = LatencyBucket()   # begin -> abort (deterministic only)

    def rollover(self):
        # super().rollover() emits + resets rss/cpu/latency/bytes/messages and
        # the window/measurement markers; swap-and-append the txn buckets the
        # same way (so a measurement arriving mid-rollover lands in the fresh
        # bucket rather than being double-counted).
        result = super().rollover()
        transactions, self.transactions = self.transactions, Bucket()
        commit_latency, self.commit_latency = self.commit_latency, LatencyBucket()
        abort_latency, self.abort_latency = self.abort_latency, LatencyBucket()
        result["transactions"] = transactions.rollover()
        result["commit_latency"] = commit_latency.rollover()
        result["abort_latency"] = abort_latency.rollover()
        return result


metrics = TransactionalMetrics()

# --------------------------------------------------------------------------
# Shared statistics written by all producer worker threads, guarded by
# stats_lock (contention is low: once per committed record for the per-record
# histogram, once per transaction for the commit/abort histograms). Mirrors the
# C harness's stats_mutex and Java's HIST_LOCK.
# --------------------------------------------------------------------------
stats_lock = Lock()
completed_messages = 0   # committed records
verified = 0             # committed records that passed verification
committed_transactions = 0
aborted_transactions = 0   # every abort, ABORT_RATE's and error-driven
aborted_records = 0
# The aborts forced by an error rather than ABORT_RATE; any fails the run.
error_aborted_transactions = 0
# Exact latency sums / minima / maxima in ns (time.perf_counter_ns() stamps):
# the summary's min/avg/max. The percentiles come from the floor-ms histograms
# (1 ms buckets plus one overflow bucket, as the native harnesses).
total_latency_ns = 0
min_latency_ns = None
max_latency_ns = 0
total_commit_latency_ns = 0
min_commit_latency_ns = None
max_commit_latency_ns = 0
total_abort_latency_ns = 0
min_abort_latency_ns = None
max_abort_latency_ns = 0
latency_hist = [0] * (MAX_LATENCY_MS + 2)
commit_latency_hist = [0] * (MAX_LATENCY_MS + 2)
abort_latency_hist = [0] * (MAX_LATENCY_MS + 2)
# EOS count mode: TOTAL source records processed across all producers. Bumped
# by a batch's size once its transaction has finished (committed, aborted or
# failed); every worker stops at a transaction boundary once it reaches
# NUM_MESSAGES. Guarded by stats_lock.
eos_processed_records = 0
# When any EOS producer last finished a non-empty batch (time.monotonic()). The
# idle safety net watches this shared value rather than a worker's own polls, so
# a producer that owns no source partitions cannot fail a run the others are
# still making progress on.
eos_last_progress = time.monotonic()
# Produce mode: records sent by every producer worker, added once per worker as
# it stops (for the `capped:` line). Guarded by stats_lock.
records_sent_total = 0
# Set when a counted run stopped at the time cap (see COUNTED_RUN_CAP_SLACK_S).
# Only ever set to True, like run_failed.
run_capped = False
# Set when the run must exit non-zero: a failed warmup, a worker failure (client
# creation, init/begin_transaction, an unexpected exception escaping a worker),
# a produce rejected inside a transaction, an error-driven abort, the EOS idle
# safety net, an unwritable results.json, or a committed/verified mismatch.
# Only ever set to True, so the
# unguarded write from several worker threads is safe.
run_failed = False


def mark_run_failed(reason):
    """Log ``reason`` and fail the run (non-zero exit status)."""
    global run_failed
    print(f"ERROR: {reason}", file=sys.stderr, flush=True)
    run_failed = True


def eos_add_processed(records):
    """Add a finished transaction's source-record count to the shared EOS
    counter."""
    global eos_processed_records
    with stats_lock:
        eos_processed_records += records


def eos_target_reached():
    """True once the shared EOS counter has reached NUM_MESSAGES (count mode)."""
    with stats_lock:
        return eos_processed_records >= num_messages


def record_commit(commit_latency_ns):
    """Record one committed transaction's commit latency (ns)."""
    global total_commit_latency_ns, min_commit_latency_ns, max_commit_latency_ns
    global committed_transactions
    with stats_lock:
        metrics.transactions.add_measurement(1)
        metrics.commit_latency.add_measurement(commit_latency_ns / 1_000_000)
        committed_transactions += 1
        total_commit_latency_ns += commit_latency_ns
        if commit_latency_ns > max_commit_latency_ns:
            max_commit_latency_ns = commit_latency_ns
        if min_commit_latency_ns is None or commit_latency_ns < min_commit_latency_ns:
            min_commit_latency_ns = commit_latency_ns
        commit_latency_hist[latency_bucket(commit_latency_ns)] += 1


def record_abort(abort_latency_ns, records):
    """Record one aborted transaction's abort latency (ns) plus its attempted
    record count. Deterministic-abort path only (symmetric with commit)."""
    global total_abort_latency_ns, min_abort_latency_ns, max_abort_latency_ns
    global aborted_transactions, aborted_records
    with stats_lock:
        metrics.abort_latency.add_measurement(abort_latency_ns / 1_000_000)
        aborted_transactions += 1
        aborted_records += records
        total_abort_latency_ns += abort_latency_ns
        if abort_latency_ns > max_abort_latency_ns:
            max_abort_latency_ns = abort_latency_ns
        if min_abort_latency_ns is None or abort_latency_ns < min_abort_latency_ns:
            min_abort_latency_ns = abort_latency_ns
        abort_latency_hist[latency_bucket(abort_latency_ns)] += 1


def record_error_abort(records, error=True):
    """Count an error-driven abort (a failed commit / send_offsets, or a produce
    rejected inside the transaction): it is aborted but contributes NO
    abort-latency sample (matching the native harnesses, which only measure the
    deterministic-abort path), and is counted apart as well, in
    error_aborted_transactions, which fails the run (as the Java harness).
    ``error=False``: aborted because the run is terminating, not an error."""
    global aborted_transactions, aborted_records, error_aborted_transactions
    with stats_lock:
        aborted_transactions += 1
        aborted_records += records
        if error:
            error_aborted_transactions += 1


def record_committed_record(latency_ns, ok):
    """Record one committed record's per-record latency (ns) + throughput."""
    global completed_messages, verified
    global total_latency_ns, min_latency_ns, max_latency_ns
    with stats_lock:
        metrics.latency.add_measurement(latency_ns / 1_000_000)
        metrics.messages.add_measurement(1)
        metrics.bytes.add_measurement(message_size)
        completed_messages += 1
        if ok:
            verified += 1
        total_latency_ns += latency_ns
        if latency_ns > max_latency_ns:
            max_latency_ns = latency_ns
        if min_latency_ns is None or latency_ns < min_latency_ns:
            min_latency_ns = latency_ns
        latency_hist[latency_bucket(latency_ns)] += 1


def add_records_sent(records):
    """Add a stopped produce-mode worker's sent-record count to the total."""
    global records_sent_total
    with stats_lock:
        records_sent_total += records


# Deterministic, evenly-spread abort selection (Bresenham). Per-producer 0-based
# transaction index i; abort iff floor((i+1)*rate) > floor(i*rate). Identical
# IEEE-754 arithmetic to the Rust/C/Java harnesses.
def should_abort(txn_index, rate):
    if rate <= 0.0:
        return False
    i = float(txn_index)
    return math.floor((i + 1.0) * rate) > math.floor(i * rate)


def now_ms():
    """Wall-clock ms: the metrics.jsonl window / measurement markers only."""
    return int(time.time() * 1000)


def now_ns():
    """Monotonic ns: every latency stamp, the measured interval, the rate
    pacing and the duration bounds."""
    return time.perf_counter_ns()


# --------------------------------------------------------------------------
# Configuration builders
# --------------------------------------------------------------------------
def sasl_config_from_env(for_v2):
    """SASL config from the environment. ``for_v2`` selects the librdkafka form
    (username/password) vs. the Java/Rust form (jaas.config)."""
    security_protocol = os.environ.get("SECURITY_PROTOCOL", None)
    sasl_mechanism = os.environ.get("SASL_MECHANISM", None)
    sasl_username = os.environ.get("SASL_USERNAME", None)
    sasl_password = os.environ.get("SASL_PASSWORD", None)
    enabled = security_protocol in ("SASL_PLAINTEXT", "SASL_SSL") and \
        all([sasl_mechanism, sasl_username, sasl_password])
    if not enabled:
        return {}
    if for_v2:
        return {
            "security.protocol": security_protocol,
            "sasl.mechanism": sasl_mechanism,
            "sasl.username": sasl_username,
            "sasl.password": sasl_password,
        }
    # The Java client (and the Java seed producer) needs the login module that
    # matches the mechanism: ScramLoginModule for SCRAM-SHA-256/512.
    login_module = ("org.apache.kafka.common.security.scram.ScramLoginModule"
                    if sasl_mechanism.startswith("SCRAM")
                    else "org.apache.kafka.common.security.plain.PlainLoginModule")
    jaas = (
        f"{login_module} required \n\t"
        f"username=\"{sasl_username}\" \n\tpassword=\"{sasl_password}\";")
    return {
        "security.protocol": security_protocol,
        "sasl.mechanism": sasl_mechanism,
        "sasl.jaas.config": jaas,
    }


def producer_config(bootstrap_servers, txn_id):
    """Producer config for one transactional producer. Transactions force
    enable.idempotence=true and acks=all (the client rejects transactional.id
    otherwise)."""
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": f"{('python-librdkafka' if v2 else 'python-rust')}-txn-{txn_id}",
        "transactional.id": txn_id,
        "enable.idempotence": "true",
        "acks": "all",
    }
    conf.update(sasl_config_from_env(for_v2=v2))
    if not use_defaults:
        batch_size = 1024 * 1024
        if "BATCH_SIZE" in os.environ:
            batch_size = int(os.environ["BATCH_SIZE"]) * 1024
        if "MAX_REQUEST_SIZE" in os.environ:
            max_request_size = int(os.environ["MAX_REQUEST_SIZE"]) * 1024
        else:
            max_request_size = batch_size * 64
        # Capped at 8 MiB, set or not, as the Rust/C/Java harnesses do.
        max_request_size = min(max_request_size, 8 * 1024 * 1024)
        compression = os.environ.get("COMPRESSION_TYPE", "none")
        linger = os.environ.get("LINGER_MS", "5")
        if v2:
            conf["batch.size"] = batch_size
            conf["message.max.bytes"] = max_request_size
            if "MAX_IN_FLIGHT" in os.environ:
                conf["max.in.flight.requests.per.connection"] = os.environ["MAX_IN_FLIGHT"]
        else:
            conf["batch.size"] = batch_size
            conf["max.request.size"] = max_request_size
            # The OS default (autotuned) rather than the client's 128 KiB, as librdkafka uses.
            conf["send.buffer.bytes"] = -1
            if "MAX_IN_FLIGHT" in os.environ:
                conf["max.in.flight.requests.per.connection"] = os.environ["MAX_IN_FLIGHT"]
        # BUFFER_MEMORY is in MiB, applied as the base harness does.
        if "BUFFER_MEMORY" in os.environ:
            buffer_memory = int(os.environ["BUFFER_MEMORY"]) * 1024 * 1024  # Convert MB to bytes
            if not v2:
                conf["buffer.memory"] = buffer_memory
            else:
                conf["queue.buffering.max.kbytes"] = buffer_memory // 1024  # Convert bytes to KB
                conf["queue.buffering.max.messages"] = 2147483647
        conf["compression.type"] = compression
        conf["linger.ms"] = linger
    return conf


def consumer_config(bootstrap_servers):
    """EOS consumer config. KIP-848 (group.protocol=consumer), auto-commit off
    (offsets flow through the transaction) and read_committed isolation. The
    python-rust binding is KIP-848-only; the librdkafka backend is set to
    KIP-848 too — needs a KIP-848-capable broker + client."""
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        # KIP-848 for BOTH backends (uniform across all harnesses).
        "group.protocol": "consumer",
        "enable.auto.commit": "false",
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "client.id": f"{('python-librdkafka' if v2 else 'python-rust')}-txn-consumer-{group_id}",
    }
    conf.update(sasl_config_from_env(for_v2=v2))
    if not v2:
        # max.poll.records is a Java/Rust consumer knob (not a librdkafka one);
        # the v2 backend bounds the batch via consume(num_messages=...) instead.
        conf["max.poll.records"] = str(records_per_transaction)
    return conf


def print_configuration(conf):
    print(f"Key size: {key_size} bytes")
    print(f"Value size: {value_size} bytes")
    print(f"Records per transaction: {records_per_transaction}")
    print(f"Abort rate: {abort_rate}")
    print(f"Transactional producers: {num_transactional_producers}")
    print(f"Transactional id base: {transactional_id}")
    print(f"TXN_MODE: {txn_mode}")
    if eos_mode:
        print(f"Source topic: {source_topic}")
        print(f"Consumer group id: {group_id}")
        if kafka_bin:
            print(f"Source seeding: kafka-producer-perf-test.sh from {kafka_bin} "
                  f"(throughput={seed_throughput}, num-records={seed_record_count()})")
        else:
            print("Source seeding: none (KAFKA_BIN unset; SOURCE_TOPIC assumed "
                  "pre-populated)")
    print(f"Verify: {do_verify}")
    print("enable.idempotence: true (forced for transactions)")
    print("Producer configuration:")
    for k, val in conf.items():
        if k in ("sasl.jaas.config", "sasl.password"):
            print(f"  {k}: <hidden>")
        else:
            print(f"  {k}: {val}")


# --------------------------------------------------------------------------
# Backend-neutral producer/consumer creation.
# --------------------------------------------------------------------------
def create_producer(bootstrap_servers, txn_id):
    conf = producer_config(bootstrap_servers, txn_id)
    if v2:
        from confluent_kafka import Producer as CKProducer
        return CKProducer(conf)
    from confluent_kafka.producer import KafkaProducer
    return KafkaProducer(configs={k: str(val) for k, val in conf.items()})


def create_consumer(bootstrap_servers):
    conf = consumer_config(bootstrap_servers)
    if v2:
        from confluent_kafka import Consumer as CKConsumer
        c = CKConsumer(conf)
        c.subscribe([source_topic])
        return c
    from confluent_kafka.consumer import KafkaConsumer
    c = KafkaConsumer(configs={k: str(val) for k, val in conf.items()})
    c.subscribe(topics=[source_topic])
    return c


def verify_v3(md):
    """Verify a v3 RecordMetadata (offset/partition non-negative, topic matches,
    timestamp present). Returns True on pass."""
    if not do_verify:
        return True
    try:
        return (md.offset() >= 0 and md.partition() >= 0
                and md.topic() == topic_name and md.timestamp() >= 0)
    except Exception:
        return False


def verify_v2(msg):
    """Verify a v2 delivered Message. Returns True on pass."""
    if not do_verify:
        return True
    try:
        _, ts = msg.timestamp()
        return (msg.offset() >= 0 and msg.partition() >= 0
                and msg.topic() == topic_name and ts > 0)
    except Exception:
        return False


# --------------------------------------------------------------------------
# Rate limiting at the transaction boundary: immediately before
# begin_transaction, sleep until start + records_sent / rate (this producer's
# records and rate). Never inside an open transaction: that sleep would count
# in the commit latency and in the latency of the records already sent, and a
# faster client would sleep longer and look slower. The deadline is derived
# from the cumulative count, so any rate (including a fractional per-producer
# share) is honoured exactly. Matches the native transactional tests.
# --------------------------------------------------------------------------
class RateLimiter:
    def __init__(self, per_producer_rps, measured_start_ns):
        # per_producer_rps is a float (LIMIT_RPS / NUM_TRANSACTIONAL_PRODUCERS);
        # 0 / None = unlimited. measured_start_ns is on the now_ns() clock.
        self.rate = float(per_producer_rps) if per_producer_rps else 0.0
        self.start_ns = measured_start_ns

    def _wait_s(self, records_sent):
        """Seconds to sleep before the next begin_transaction, after
        ``records_sent`` records (<= 0 = none)."""
        if self.rate <= 0:
            return 0.0
        deadline_ns = self.start_ns + records_sent * 1e9 / self.rate
        return (deadline_ns - now_ns()) / 1e9

    def maybe_wait(self, records_sent):
        wait_s = self._wait_s(records_sent)
        if wait_s > 0:
            time.sleep(wait_s)

    async def maybe_wait_async(self, records_sent):
        """maybe_wait for the async workers: yields to the event loop
        (asyncio.sleep) instead of blocking it, so concurrent producer tasks keep
        progressing while one waits for its next transaction."""
        wait_s = self._wait_s(records_sent)
        if wait_s > 0:
            await asyncio.sleep(wait_s)


def _producer_shares(total, producers):
    """Split a NUM_MESSAGES target across producers: the first ``total %
    producers`` get one extra record, so the shares sum to ``total``. A share
    of 0 (fewer records than producers) means that producer has nothing to
    send — not the duration-based sentinel, so the caller must not start it."""
    base, extra = divmod(total, producers)
    return [base + (1 if k < extra else 0) for k in range(producers)]


def _time_bound_reached(measured_start_ns):
    return (now_ns() - measured_start_ns) > (test_duration_s + 1) * 1e9


def _counted_run_capped(measured_start_ns):
    """Count mode: True (and the run is marked capped) once the measured time
    reaches TEST_DURATION_SECONDS + COUNTED_RUN_CAP_SLACK_S. Only consulted at a
    transaction boundary, so a transaction is never split."""
    global run_capped
    if now_ns() - measured_start_ns < \
            (test_duration_s + COUNTED_RUN_CAP_SLACK_S) * 1_000_000_000:
        return False
    run_capped = True
    return True


def _produce_bound_reached(records_sent, per_producer_num_messages, measured_start_ns):
    """Produce mode: stop at this producer's share of NUM_MESSAGES (count mode,
    or at the time cap) or at the duration bound. Checked at the top of every
    loop iteration, so every path through the loop body (including the error
    paths) obeys it."""
    if terminating:
        return True
    if per_producer_num_messages > 0:
        return records_sent >= per_producer_num_messages \
            or _counted_run_capped(measured_start_ns)
    return _time_bound_reached(measured_start_ns)


def _eos_bound_reached(measured_start_ns):
    """EOS mode: stop once the shared processed-record counter reaches
    NUM_MESSAGES (count mode, or at the time cap) or at the duration bound.
    Checked at the top of every loop iteration, i.e. at a transaction boundary,
    so every path through the loop body (including the error paths) obeys it."""
    if terminating:
        return True
    if num_messages > 0:
        return eos_target_reached() or _counted_run_capped(measured_start_ns)
    return _time_bound_reached(measured_start_ns)


def _eos_note_progress():
    global eos_last_progress
    eos_last_progress = time.monotonic()


def _eos_source_exhausted(index):
    """EOS count mode idle safety net: True (and the run is failed) when no
    producer has made progress for EOS_IDLE_TIMEOUT_SECONDS while the shared
    counter is still below NUM_MESSAGES."""
    if num_messages <= 0:
        return False
    if time.monotonic() - eos_last_progress < EOS_IDLE_TIMEOUT_SECONDS:
        return False
    if eos_target_reached():
        return False
    with stats_lock:
        processed = eos_processed_records
    mark_run_failed(
        f"EOS producer {index}: source exhausted before NUM_MESSAGES was reached "
        f"(no producer made progress for {EOS_IDLE_TIMEOUT_SECONDS}s, "
        f"{processed}/{num_messages} processed)")
    return True


def _abort_after_error(producer, records, error=True):
    """Abort the open transaction after an error (rejected produce, failed
    send_offsets or commit) and count it as an error-driven abort of
    ``records`` attempted records (``error=False``: a transaction cut short by
    a signal, see record_error_abort). An abort that itself fails is only
    logged: the producer is then unusable and the next begin_transaction fails
    the worker."""
    try:
        producer.abort_transaction()
        if v2:
            producer.poll(0)  # drain purge delivery reports
    except Exception as e:  # noqa: BLE001
        print(f"abort_transaction error: {e}")
    record_error_abort(records, error)


# --------------------------------------------------------------------------
# Produce-mode worker (one per NUM_TRANSACTIONAL_PRODUCERS thread).
# --------------------------------------------------------------------------
def run_producer(index, bootstrap_servers, measured_start_ns,
                 per_producer_num_messages, per_producer_rps):
    txn_id = f"{transactional_id}-{index}"
    try:
        producer = create_producer(bootstrap_servers, txn_id)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Producer {index}: client creation failed: {e}")
        return
    n = records_per_transaction
    rate = RateLimiter(per_producer_rps, measured_start_ns)
    txn_index = 0
    records_sent = 0
    msg_count = len(generated_messages)
    try:
        producer.init_transactions()
        while not _produce_bound_reached(records_sent, per_producer_num_messages,
                                         measured_start_ns):
            # Pace at the transaction boundary only (see RateLimiter).
            rate.maybe_wait(records_sent)
            begin_ns = now_ns()
            producer.begin_transaction()

            produce_ns = []
            if v2:
                delivered = []  # list of (err, msg) appended by the DR callback
            else:
                futures = []
            rejected = None
            interrupted = False
            attempted = 0
            for _ in range(n):
                key, value = generated_messages[records_sent % msg_count]
                produce_ns.append(now_ns())
                try:
                    if v2:
                        if not _v2_produce(producer, topic_name, key, value, delivered):
                            interrupted = True
                            break
                    else:
                        from confluent_kafka.producer import ProducerRecord
                        futures.append(producer.send(
                            record=ProducerRecord(topic=topic_name, key=key, value=value)))
                except Exception as e:  # noqa: BLE001
                    rejected = e
                attempted += 1
                records_sent += 1
                if rejected is not None:
                    break

            if rejected is not None:
                # A produce rejected inside the transaction: never commit a
                # partial transaction. Abort it, count the attempted records as
                # aborted (no latency / completion) and fail the run.
                mark_run_failed(f"Producer {index}: produce rejected inside a "
                                f"transaction: {rejected}")
                _abort_after_error(producer, attempted)
            elif interrupted:
                # Terminating with the transaction partly produced (the last
                # record was not): abort it, counting the produced records as
                # aborted (not as an error), rather than commit a partial
                # transaction.
                _abort_after_error(producer, attempted, error=False)
            elif should_abort(txn_index, abort_rate):
                # Aborted transactions STILL produced their N records above; on
                # abort those records count toward neither throughput nor latency.
                producer.abort_transaction()
                abort_ns = now_ns()
                record_abort(abort_ns - begin_ns, n)
                if v2:
                    producer.poll(0)  # drain purge delivery reports
            else:
                try:
                    producer.commit_transaction()
                except Exception as e:  # noqa: BLE001
                    # A failed commit does not kill the worker: abort, count the
                    # attempted records as aborted and carry on;
                    # the error abort fails the run at the end.
                    print(f"commit_transaction error: {e}")
                    _abort_after_error(producer, n)
                else:
                    commit_ns = now_ns()
                    record_commit(commit_ns - begin_ns)
                    results = _drain_committed(producer, delivered, n) if v2 else futures
                    for r in range(n):
                        ok = _verify_committed(results, r)
                        record_committed_record(commit_ns - produce_ns[r], ok)

            txn_index += 1
        # The wait owed for the last transaction's records, which the next
        # begin_transaction would have taken: without it a fast client ends a
        # counted run early and overstates throughput.
        if not terminating and 0 < per_producer_num_messages <= records_sent:
            rate.maybe_wait(records_sent)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Producer {index} failed: {e}")
    finally:
        add_records_sent(records_sent)
        _close_producer(producer)


# --------------------------------------------------------------------------
# EOS-mode worker (read-process-write; one per NUM_TRANSACTIONAL_PRODUCERS).
# ``per_producer_num_messages`` is unused here: the EOS message bound is the
# global processed-record counter (see _eos_bound_reached).
# --------------------------------------------------------------------------
def run_eos_producer(index, bootstrap_servers, measured_start_ns,
                     per_producer_num_messages, per_producer_rps):
    txn_id = f"{transactional_id}-{index}"
    try:
        producer = create_producer(bootstrap_servers, txn_id)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"EOS producer {index}: producer creation failed: {e}")
        return
    try:
        consumer = create_consumer(bootstrap_servers)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"EOS producer {index}: consumer creation failed: {e}")
        _close_producer(producer)
        return
    rate = RateLimiter(per_producer_rps, measured_start_ns)
    txn_index = 0
    records_sent = 0
    consecutive_empty_polls = 0
    starvation_warned = False
    try:
        producer.init_transactions()
        while not _eos_bound_reached(measured_start_ns):
            batch = _eos_poll(consumer)
            if not batch:
                # No source data this round: warn once if the source appears to be
                # starving the pipeline, then loop (bounded by the duration /
                # message target, and in count mode by the idle safety net)
                # rather than opening an empty transaction.
                consecutive_empty_polls += 1
                if consecutive_empty_polls >= 10 and not starvation_warned:
                    print(
                        f"[WARN] EOS source starved: {consecutive_empty_polls} "
                        "consecutive empty polls from the source topic — the "
                        "source producer is not keeping up (the EOS throughput "
                        "ceiling is min(source-produce-rate, txn-process-rate)); "
                        "pre-populate/seed SOURCE_TOPIC with a high-throughput "
                        "producer", file=sys.stderr)
                    starvation_warned = True
                if _eos_source_exhausted(index):
                    break
                continue
            consecutive_empty_polls = 0

            batch_records = len(batch)
            # Pace at the transaction boundary only (see RateLimiter).
            rate.maybe_wait(records_sent)
            try:
                begin_ns = now_ns()
                producer.begin_transaction()
                produce_ns = []
                if v2:
                    delivered = []
                else:
                    futures = []
                offsets = {}  # (topic, partition) -> max consumed offset + 1
                rejected = None
                interrupted = False
                attempted = 0
                for rec in batch:
                    key, value, rtopic, rpart, roff = rec
                    produce_ns.append(now_ns())
                    try:
                        if v2:
                            if not _v2_produce(producer, topic_name, key, value, delivered):
                                interrupted = True
                                break
                        else:
                            from confluent_kafka.producer import ProducerRecord
                            futures.append(producer.send(
                                record=ProducerRecord(topic=topic_name, key=key, value=value)))
                    except Exception as e:  # noqa: BLE001
                        rejected = e
                    attempted += 1
                    nxt = roff + 1
                    cur = offsets.get((rtopic, rpart))
                    if cur is None or nxt > cur:
                        offsets[(rtopic, rpart)] = nxt
                    records_sent += 1
                    if rejected is not None:
                        break

                # v2 (librdkafka): flush queued produces before the txn control ops.
                # librdkafka's produce() is async (fire-and-forget); if the batch is
                # still un-flushed when abort_transaction() runs, those in-flight
                # ProduceRequests are purged (_PURGE_QUEUE) but the idempotent
                # base-sequence counter has already advanced, so the next txn's
                # produce to the same partition goes out ahead of the broker's
                # expected next-seq -> broker OUT_OF_ORDER_SEQUENCE_NUMBER -> the
                # transaction flips to a fatal AbortableError. Flushing persists the
                # batch first, so an abort has nothing to purge and the sequence
                # stays in step. (The rust/v3 path drains its accumulator before
                # control ops internally, so it never hits this.)
                if v2:
                    producer.flush()

                if rejected is not None:
                    # A produce rejected inside the transaction: do NOT send the
                    # offsets (the source must not advance without its output) and
                    # do NOT commit. Abort, count the attempted records as aborted
                    # and fail the run.
                    mark_run_failed(f"EOS producer {index}: produce rejected inside "
                                    f"a transaction: {rejected}")
                    _abort_after_error(producer, attempted)
                    continue  # the loop-top bound check still applies
                if interrupted:
                    # Terminating with the batch partly produced: abort, as in
                    # the produce loop, without sending the offsets.
                    _abort_after_error(producer, attempted, error=False)
                    continue  # the loop-top bound check stops the worker

                # Send the consumed offsets to the transaction (offset + 1 per
                # partition, with the consumer group metadata).
                try:
                    _send_offsets(producer, consumer, offsets)
                except Exception as e:  # noqa: BLE001
                    print(f"send_offsets_to_transaction error: {e}")
                    _abort_after_error(producer, batch_records)
                    continue  # the loop-top bound check still applies

                if should_abort(txn_index, abort_rate):
                    producer.abort_transaction()
                    abort_ns = now_ns()
                    record_abort(abort_ns - begin_ns, batch_records)
                    if v2:
                        producer.poll(0)
                else:
                    try:
                        producer.commit_transaction()
                    except Exception as e:  # noqa: BLE001
                        # A failed commit does not kill the worker: abort, count
                        # the attempted records as aborted and carry on;
                        # the error abort fails the run at the end.
                        print(f"commit_transaction error: {e}")
                        _abort_after_error(producer, batch_records)
                    else:
                        commit_ns = now_ns()
                        record_commit(commit_ns - begin_ns)
                        results = _drain_committed(producer, delivered, batch_records) \
                            if v2 else futures
                        for r in range(batch_records):
                            ok = _verify_committed(results, r)
                            record_committed_record(commit_ns - produce_ns[r], ok)
            finally:
                # The batch's transaction is finished (committed, aborted or
                # failed): count its source records toward the global EOS bound.
                eos_add_processed(batch_records)
                txn_index += 1
                _eos_note_progress()
        # This producer's owed wait, as in the produce loop.
        if not terminating and num_messages > 0 and eos_target_reached():
            rate.maybe_wait(records_sent)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"EOS producer {index} failed: {e}")
    finally:
        _close_producer(producer)
        _close_consumer(consumer)


# --------------------------------------------------------------------------
# Backend-specific helpers.
# --------------------------------------------------------------------------
def _v2_produce(producer, topic, key, value, delivered):
    """librdkafka produce with a per-record delivery callback that appends
    (err, msg) to ``delivered``. Retries on local queue overflow until the run
    is terminating. Returns whether the record was produced."""
    def cb(err, msg):
        delivered.append((err, msg))
    while not terminating:
        try:
            producer.produce(topic=topic, key=key, value=value, callback=cb)
            return True
        except BufferError:
            producer.poll(0.001)
    return False


def _drain_committed(producer, delivered, n):
    """v2 only: after commit_transaction() (which flushes), serve delivery
    reports until all N have fired (or a short deadline). Returns the list of
    delivered (err, msg) tuples for verification."""
    deadline = time.time() + 30
    while len(delivered) < n and time.time() < deadline:
        producer.poll(0.1)
    return delivered


def _verify_committed(results, r):
    """Return True if record ``r`` in ``results`` verified. ``results`` is a list
    of KafkaFuture (v3) or (err, msg) tuples (v2)."""
    try:
        if v2:
            if r >= len(results):
                return False
            err, msg = results[r]
            if err is not None:
                print(f"Delivery failed: {err}")
                return False
            return verify_v2(msg)
        return verify_v3(results[r].get())
    except Exception as e:  # noqa: BLE001
        print(f"Produce call resulted in exception: {e}")
        return False


def _eos_poll(consumer):
    """Poll the source for up to RECORDS_PER_TRANSACTION records, bounded by
    EOS_POLL_TIMEOUT_MS. Returns a list of (key, value, topic, partition,
    offset) tuples; an empty list means no source data this round."""
    out = []
    if v2:
        msgs = consumer.consume(num_messages=records_per_transaction,
                                timeout=EOS_POLL_TIMEOUT_MS / 1000.0)
        for msg in msgs:
            if msg is None or msg.error() is not None:
                continue
            out.append((msg.key(), msg.value(), msg.topic(),
                        msg.partition(), msg.offset()))
    else:
        records = consumer.poll(timeout=EOS_POLL_TIMEOUT_MS / 1000.0)
        if records is not None and not records.is_empty():
            for rec in records:
                key = bytes(rec.key()) if rec.key() is not None else None
                value = bytes(rec.value()) if rec.value() is not None else None
                out.append((key, value, rec.topic(), rec.partition(), rec.offset()))
    return out


def _send_offsets(producer, consumer, offsets):
    """Send consumed offsets to the transaction, in the shape each backend
    expects."""
    if v2:
        from confluent_kafka import TopicPartition as CKTopicPartition
        offsets_list = [CKTopicPartition(t, p, off)
                        for (t, p), off in offsets.items()]
        producer.send_offsets_to_transaction(
            offsets_list, consumer.consumer_group_metadata())
    else:
        from confluent_kafka.common import TopicPartition
        from confluent_kafka.consumer import OffsetAndMetadata
        offset_map = {TopicPartition(topic=t, partition=p): OffsetAndMetadata(offset=off)
                      for (t, p), off in offsets.items()}
        producer.send_offsets_to_transaction(
            offsets=offset_map, group_metadata=consumer.group_metadata())


def _close_producer(producer):
    try:
        if v2:
            producer.flush()
        else:
            producer.close()
    except Exception:  # noqa: BLE001
        pass


def _close_consumer(consumer):
    try:
        consumer.close()
    except Exception:  # noqa: BLE001
        pass


# --------------------------------------------------------------------------
# Warmup — a few single-record transactions on one producer, to warm up
# connections. Mirrors the single-producer warmup of the native harnesses.
# --------------------------------------------------------------------------
def run_warmup(bootstrap_servers):
    """Returns False when the warmup failed (and fails the run); a warmup cut
    short by a signal is not a failure."""
    print(f"Warming up for {warmup_s} seconds ...")
    producer = None
    try:
        producer = create_producer(bootstrap_servers, f"{transactional_id}-warmup")
        producer.init_transactions()
        warmup_end = time.time_ns() + warmup_s * 1_000_000_000
        i = 0
        msg_count = len(generated_messages)
        while time.time_ns() < warmup_end and not terminating:
            producer.begin_transaction()
            key, value = generated_messages[i % msg_count]
            if v2:
                delivered = []
                if not _v2_produce(producer, topic_name, key, value, delivered):
                    break  # terminating
                producer.commit_transaction()
                results = _drain_committed(producer, delivered, 1)
            else:
                from confluent_kafka.producer import ProducerRecord
                results = [producer.send(
                    record=ProducerRecord(topic=topic_name, key=key, value=value))]
                producer.commit_transaction()
            if not _verify_committed(results, 0):
                mark_run_failed("Warmup failed due to message verification error")
                return False
            time.sleep(0.1)
            i += 1
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Warmup failed: {e}")
        return False
    finally:
        if producer is not None:
            _close_producer(producer)
    print("Warmup complete.")
    return True


# --------------------------------------------------------------------------
# Summary + results.json
# --------------------------------------------------------------------------
def _summary_bucket(hist, total_ns, min_ns, max_ns):
    """One latency block of results.json: the percentiles from the floor-ms
    histogram, min/avg/max exact (ms) from the ns sum / min / max."""
    total = sum(hist)
    return {
        "min": round(min_ns / 1_000_000, 2) if total > 0 and min_ns is not None else 0.0,
        "avg": round(total_ns / total / 1_000_000, 2) if total > 0 else 0.0,
        "p50": percentile_from_hist(hist, 0.50),
        "p90": percentile_from_hist(hist, 0.90),
        "p95": percentile_from_hist(hist, 0.95),
        "p99": percentile_from_hist(hist, 0.99),
        "p999": percentile_from_hist(hist, 0.999),
        "max": round(max_ns / 1_000_000, 2) if total > 0 else 0.0,
    }


def print_summary(measured_secs):
    latency_budget_exceeded = False
    ext = metrics.external_metrics_aggregations()
    avg_cpu = ext["average_cpu"] if ext["total_external_metrics"] > 0 else 0.0
    avg_rss_kib = (ext["average_rss"] / 1024.0) if ext["total_external_metrics"] > 0 else 0.0

    msg_rate = completed_messages / measured_secs if measured_secs > 0 else 0.0
    mib_rate = (completed_messages * message_size) / (1024.0 * 1024.0) / measured_secs \
        if measured_secs > 0 else 0.0
    txn_rate = committed_transactions / measured_secs if measured_secs > 0 else 0.0

    p99 = percentile_from_hist(latency_hist, 0.99)
    print()
    print(f"Duration: {measured_secs * 1000.0:.2f} ms")
    if ext["total_external_metrics"] > 0:
        print(f"Average CPU: {avg_cpu:.2f} %")
        print(f"Average RSS: {avg_rss_kib:.2f} KiB")
    else:
        print("No external metrics collected")
    print(f"Committed transactions: {committed_transactions}")
    print(f"Aborted transactions: {aborted_transactions}")
    print(f"Aborted records: {aborted_records}")
    print(f"Error-driven aborted transactions: {error_aborted_transactions}")
    print(f"Committed records: {completed_messages}")
    if eos_mode:
        print(f"EOS source records processed: {eos_processed_records}")
    print(f"Average rate msg/s: {msg_rate:.2f} msg/s")
    print(f"Average rate MiB/s: {mib_rate:.2f} MiB/s")
    print(f"Transactions/s: {txn_rate:.2f}")
    print(f"p99 per-record latency: {p99} ms")
    print(f"p99 commit latency: {percentile_from_hist(commit_latency_hist, 0.99)} ms")
    print(f"p99 abort latency: {percentile_from_hist(abort_latency_hist, 0.99)} ms")

    client = ("python-librdkafka" if v2 else "python-rust") + "-txn"
    results = {
        "test": "producer",
        "client": client,
        "topic": topic_name,
        "messages_measured": completed_messages,
        "duration_s": round(measured_secs, 2),
        "throughput_msg_s": round(msg_rate, 2),
        "throughput_mib_s": round(mib_rate, 2),
        "committed_transactions": committed_transactions,
        "aborted_transactions": aborted_transactions,
        "aborted_records": aborted_records,
        "error_aborted_transactions": error_aborted_transactions,
        "transactions_per_s": round(txn_rate, 2),
        "latency_ms": _summary_bucket(
            latency_hist, total_latency_ns, min_latency_ns, max_latency_ns),
        "commit_latency_ms": _summary_bucket(
            commit_latency_hist, total_commit_latency_ns, min_commit_latency_ns,
            max_commit_latency_ns),
        "abort_latency_ms": _summary_bucket(
            abort_latency_hist, total_abort_latency_ns, min_abort_latency_ns,
            max_abort_latency_ns),
        "cpu_avg_pct": round(avg_cpu, 2),
        "rss_avg_kib": round(avg_rss_kib, 2),
    }
    try:
        with open(results_file, "w") as fh:
            json.dump(results, fh, indent=2)
        print(f"Results summary written to: {results_file}")
    except OSError as e:
        # The machine-readable summary is the run's primary artifact: fail the
        # run rather than exit 0 without it.
        mark_run_failed(f"Failed to write {results_file}: {e}")

    if p99_limit_ms > 0 and p99 > p99_limit_ms:
        latency_budget_exceeded = True
        print(f"p99 per-record latency {p99} ms exceeds budget {p99_limit_ms} ms")
    return latency_budget_exceeded


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def seed_record_count():
    """Number of records to seed into SOURCE_TOPIC via kafka-producer-perf-test.sh.

    Sized to outlast the whole measured window so the EOS consumer is never
    starved: an explicit SEED_COUNT wins; else NUM_MESSAGES when set; else
    ``sizing_rate x (duration + 30)``, where sizing_rate is SEED_THROUGHPUT when
    positive, otherwise a generous default. Mirrors the Rust harness's
    ``seed_record_count``.
    """
    if seed_count_env is not None:
        return max(1, int(seed_count_env))
    if num_messages > 0:
        return num_messages
    sizing_rate = seed_throughput if seed_throughput > 0 else 125_000
    return max(1, sizing_rate * (test_duration_s + 30))


def spawn_seed_producer(bootstrap_servers, total_records):
    """Seed SOURCE_TOPIC by spawning Kafka's standard kafka-producer-perf-test.sh
    (a plain Java producer) from ``$KAFKA_BIN`` — the SAME mechanism the consumer
    perf tests use to generate their input load (consumer_performance_test.py
    ``spawn_producer``, rust/consumer-perf/src/main.rs). Canonical, cross-language
    EOS seeding: fill the source at high throughput before the measured interval.

    Seed-then-run: waits for the child to finish so the source is fully populated
    before the measured clock starts. SASL/security goes through a Java
    ``--producer.config`` properties file (its jaas value contains multiple '=',
    which ``--producer-props`` cannot carry). Returns True on success, False on a
    spawn/exit failure (surfaced as a non-fatal warning; the run then relies on
    whatever data SOURCE_TOPIC already holds).
    """
    bin_path = os.path.join(kafka_bin, "kafka-producer-perf-test.sh")
    record_size = max(1, message_size)
    # bootstrap + acks + SASL through a .properties file, exactly as
    # consumer_performance_test.py's spawn_producer does. The spawned tool is
    # Kafka's Java kafka-producer-perf-test.sh REGARDLESS of this harness's own
    # backend, so it needs the Java jaas form (for_v2=False) — the librdkafka
    # form (sasl.username/password) would fail to authenticate. Matches
    # consumer_performance_test.py:404 (v2=False).
    props = {"bootstrap.servers": bootstrap_servers, "acks": "1"}
    props.update(sasl_config_from_env(for_v2=False))
    fd, props_path = tempfile.mkstemp(prefix="txn_seed_", suffix=".properties")
    with os.fdopen(fd, "w") as f:
        for k, v in props.items():
            # A Java .properties value must be one logical line (a raw newline
            # ends the entry); collapse whitespace runs like the consumer harness.
            one_line = " ".join(str(v).split())
            f.write(f"{k}={one_line}\n")
    cmd = [
        bin_path,
        "--topic", source_topic,
        "--num-records", str(total_records),
        "--record-size", str(record_size),
        "--throughput", str(seed_throughput),
        "--producer.config", props_path,
    ]
    kind = "PEAK/unbounded" if seed_throughput < 0 else "fixed msg/s"
    print(f">>> Seeding source topic '{source_topic}' via {bin_path}: "
          f"throughput={seed_throughput} ({kind}), {record_size} bytes, "
          f"{total_records} records", flush=True)
    # Capture output so a silent seeder failure (which looks like "no data" on the
    # consumer side) stays inspectable, mirroring consumer_performance_test.py.
    try:
        with open("seed_producer.log", "w") as log:
            rc = subprocess.call(cmd, stdout=log, stderr=subprocess.STDOUT)
    except OSError as e:
        print(f"WARN: could not spawn kafka-producer-perf-test.sh from KAFKA_BIN "
              f"({e}); assuming SOURCE_TOPIC is pre-populated", file=sys.stderr)
        return False
    finally:
        try:
            os.remove(props_path)
        except OSError:
            pass
    if rc != 0:
        print(f"WARN: kafka-producer-perf-test.sh exited {rc}; see "
              f"seed_producer.log (assuming SOURCE_TOPIC has data)",
              file=sys.stderr)
        return False
    return True


# --------------------------------------------------------------------------
# Async twins (ASYNC=True): drive the async transaction API — v3
# AsyncKafkaProducer / v2 confluent_kafka.aio.AIOProducer — with awaited control
# ops and async sends. This exercises the async drain-before-control-ops path
# (each control op awaits the send tray drain before running). One asyncio task
# per NUM_TRANSACTIONAL_PRODUCERS; the EOS source poll uses the sync consumer
# (a blocking poll is fine for the single-producer scenarios and keeps the
# produce + control-op path fully async).
# --------------------------------------------------------------------------
def create_async_producer(bootstrap_servers, txn_id):
    conf = producer_config(bootstrap_servers, txn_id)
    if v2:
        from confluent_kafka.aio.producer import AIOProducer
        return AIOProducer({k: str(val) for k, val in conf.items()})
    from confluent_kafka.producer import AsyncKafkaProducer
    return AsyncKafkaProducer(configs={k: str(val) for k, val in conf.items()})


async def _async_send(producer, key, value):
    """Async produce; returns the delivery future (v2 AIOProducer.produce's
    awaitable / v3 AsyncKafkaProducer.send's AsyncKafkaFuture, read with
    :func:`_delivery`)."""
    if v2:
        return await producer.produce(topic=topic_name, key=key, value=value)
    from confluent_kafka.producer import ProducerRecord
    return await producer.send(record=ProducerRecord(topic=topic_name, key=key, value=value))


def _delivery(future):
    """The awaitable of a delivery future from :func:`_async_send`: v3's
    ``AsyncKafkaFuture`` is read through its ``get()``."""
    return future if v2 else future.get()


async def _send_offsets_async(producer, consumer, offsets):
    if v2:
        from confluent_kafka import TopicPartition as CKTopicPartition
        offsets_list = [CKTopicPartition(t, p, off) for (t, p), off in offsets.items()]
        await producer.send_offsets_to_transaction(
            offsets_list, consumer.consumer_group_metadata())
    else:
        from confluent_kafka.common import TopicPartition
        from confluent_kafka.consumer import OffsetAndMetadata
        offset_map = {TopicPartition(topic=t, partition=p): OffsetAndMetadata(offset=off)
                      for (t, p), off in offsets.items()}
        await producer.send_offsets_to_transaction(
            offsets=offset_map, group_metadata=consumer.group_metadata())


def _verify_async_result(res):
    """Verify one gathered produce result (RecordMetadata v3 / Message v2 /
    Exception from return_exceptions gather)."""
    try:
        if isinstance(res, BaseException):
            print(f"Produce call resulted in exception: {res}")
            return False
        return verify_v2(res) if v2 else verify_v3(res)
    except Exception as e:  # noqa: BLE001
        print(f"verify error: {e}")
        return False


async def _close_producer_async(producer):
    try:
        if v2:
            await producer.flush()
        await producer.close()
    except Exception:  # noqa: BLE001
        pass


async def _abort_after_error_async(producer, records):
    """_abort_after_error for the async workers."""
    try:
        await producer.abort_transaction()
    except Exception as e:  # noqa: BLE001
        print(f"abort_transaction error (async): {e}")
    record_error_abort(records)


async def run_producer_async(index, bootstrap_servers, measured_start_ns,
                             per_producer_num_messages, per_producer_rps):
    txn_id = f"{transactional_id}-{index}"
    try:
        producer = create_async_producer(bootstrap_servers, txn_id)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Async producer {index}: client creation failed: {e}")
        return
    n = records_per_transaction
    rate = RateLimiter(per_producer_rps, measured_start_ns)
    txn_index = 0
    records_sent = 0
    msg_count = len(generated_messages)
    try:
        await producer.init_transactions()
        while not _produce_bound_reached(records_sent, per_producer_num_messages,
                                         measured_start_ns):
            # Pace at the transaction boundary only (see RateLimiter).
            await rate.maybe_wait_async(records_sent)
            begin_ns = now_ns()
            await producer.begin_transaction()
            produce_ns = []
            futures = []
            rejected = None
            attempted = 0
            for _ in range(n):
                key, value = generated_messages[records_sent % msg_count]
                produce_ns.append(now_ns())
                attempted += 1
                try:
                    futures.append(await _async_send(producer, key, value))
                except Exception as e:  # noqa: BLE001
                    rejected = e
                records_sent += 1
                if rejected is not None:
                    break
            if rejected is not None:
                # A produce rejected inside the transaction: abort it, count the
                # attempted records as aborted (no latency / completion) and fail
                # the run.
                mark_run_failed(f"Async producer {index}: produce rejected inside a "
                                f"transaction: {rejected}")
                await _abort_after_error_async(producer, attempted)
            elif should_abort(txn_index, abort_rate):
                await producer.abort_transaction()
                abort_ns = now_ns()
                record_abort(abort_ns - begin_ns, n)
            else:
                try:
                    await producer.commit_transaction()
                except Exception as e:  # noqa: BLE001
                    # A failed commit does not kill the worker: abort, count the
                    # attempted records as aborted and carry on;
                    # the error abort fails the run at the end.
                    print(f"commit_transaction error (async): {e}")
                    await _abort_after_error_async(producer, n)
                else:
                    commit_ns = now_ns()
                    record_commit(commit_ns - begin_ns)
                    results = await asyncio.gather(*map(_delivery, futures),
                                                   return_exceptions=True)
                    for r in range(n):
                        ok = _verify_async_result(results[r]) if r < len(results) else False
                        record_committed_record(commit_ns - produce_ns[r], ok)
            txn_index += 1
        # The wait owed for the last transaction's records, which the next
        # begin_transaction would have taken: without it a fast client ends a
        # counted run early and overstates throughput.
        if not terminating and 0 < per_producer_num_messages <= records_sent:
            await rate.maybe_wait_async(records_sent)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Async producer {index} failed: {e}")
    finally:
        add_records_sent(records_sent)
        await _close_producer_async(producer)


async def run_eos_producer_async(index, bootstrap_servers, measured_start_ns,
                                 per_producer_num_messages, per_producer_rps):
    # ``per_producer_num_messages`` is unused: the EOS message bound is the
    # global processed-record counter (see _eos_bound_reached).
    txn_id = f"{transactional_id}-{index}"
    try:
        producer = create_async_producer(bootstrap_servers, txn_id)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Async EOS producer {index}: producer creation failed: {e}")
        return
    try:
        consumer = create_consumer(bootstrap_servers)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Async EOS producer {index}: consumer creation failed: {e}")
        await _close_producer_async(producer)
        return
    rate = RateLimiter(per_producer_rps, measured_start_ns)
    txn_index = 0
    records_sent = 0
    consecutive_empty_polls = 0
    starvation_warned = False
    try:
        await producer.init_transactions()
        while not _eos_bound_reached(measured_start_ns):
            # The consumer poll blocks for up to EOS_POLL_TIMEOUT_MS: run it on a
            # worker thread so it doesn't stall the other producer tasks on the
            # event loop. Each consumer is only ever polled by its own task.
            batch = await asyncio.to_thread(_eos_poll, consumer)
            if not batch:
                consecutive_empty_polls += 1
                if consecutive_empty_polls >= 10 and not starvation_warned:
                    print("[WARN] EOS source starved (async): consecutive empty "
                          "polls from the source topic — seed SOURCE_TOPIC.",
                          file=sys.stderr)
                    starvation_warned = True
                if _eos_source_exhausted(index):
                    break
                await asyncio.sleep(0)
                continue
            consecutive_empty_polls = 0
            batch_records = len(batch)
            # Pace at the transaction boundary only (see RateLimiter).
            await rate.maybe_wait_async(records_sent)
            try:
                begin_ns = now_ns()
                await producer.begin_transaction()
                produce_ns = []
                futures = []
                offsets = {}
                rejected = None
                attempted = 0
                for rec in batch:
                    key, value, rtopic, rpart, roff = rec
                    produce_ns.append(now_ns())
                    attempted += 1
                    try:
                        futures.append(await _async_send(producer, key, value))
                    except Exception as e:  # noqa: BLE001
                        rejected = e
                    nxt = roff + 1
                    cur = offsets.get((rtopic, rpart))
                    if cur is None or nxt > cur:
                        offsets[(rtopic, rpart)] = nxt
                    records_sent += 1
                    if rejected is not None:
                        break
                if rejected is not None:
                    # A produce rejected inside the transaction: do NOT send the
                    # offsets (the source must not advance without its output) and
                    # do NOT commit. Abort, count the attempted records as aborted
                    # and fail the run.
                    mark_run_failed(f"Async EOS producer {index}: produce rejected "
                                    f"inside a transaction: {rejected}")
                    await _abort_after_error_async(producer, attempted)
                    continue  # the loop-top bound check still applies
                try:
                    await _send_offsets_async(producer, consumer, offsets)
                except Exception as e:  # noqa: BLE001
                    print(f"send_offsets_to_transaction error (async): {e}")
                    await _abort_after_error_async(producer, batch_records)
                    continue  # the loop-top bound check still applies
                if should_abort(txn_index, abort_rate):
                    await producer.abort_transaction()
                    abort_ns = now_ns()
                    record_abort(abort_ns - begin_ns, batch_records)
                else:
                    try:
                        await producer.commit_transaction()
                    except Exception as e:  # noqa: BLE001
                        # A failed commit does not kill the worker: abort, count
                        # the attempted records as aborted and carry on;
                        # the error abort fails the run at the end.
                        print(f"commit_transaction error (async): {e}")
                        await _abort_after_error_async(producer, batch_records)
                    else:
                        commit_ns = now_ns()
                        record_commit(commit_ns - begin_ns)
                        results = await asyncio.gather(*map(_delivery, futures),
                                                       return_exceptions=True)
                        for r in range(batch_records):
                            ok = _verify_async_result(results[r]) if r < len(results) else False
                            record_committed_record(commit_ns - produce_ns[r], ok)
            finally:
                # The batch's transaction is finished (committed, aborted or
                # failed): count its source records toward the global EOS bound.
                eos_add_processed(batch_records)
                txn_index += 1
                _eos_note_progress()
        # This producer's owed wait, as in the produce loop.
        if not terminating and num_messages > 0 and eos_target_reached():
            await rate.maybe_wait_async(records_sent)
    except Exception as e:  # noqa: BLE001
        mark_run_failed(f"Async EOS producer {index} failed: {e}")
    finally:
        await _close_producer_async(producer)
        _close_consumer(consumer)


async def _amain(bootstrap_servers, measured_start_ns,
                 producer_ids, shares, per_producer_rps):
    worker = run_eos_producer_async if eos_mode else run_producer_async
    await asyncio.gather(*[
        worker(k, bootstrap_servers, measured_start_ns, shares[k], per_producer_rps)
        for k in producer_ids
    ])


def main():
    bootstrap_servers = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")

    # Two modes: `produce` and `eos`. `eos` requires a SOURCE_TOPIC; any other
    # TXN_MODE is rejected outright.
    if eos_mode:
        if not source_topic:
            print("TXN_MODE=eos requires SOURCE_TOPIC (the input topic to "
                  "consume from). Aborting.", file=sys.stderr)
            sys.exit(2)
    elif txn_mode != "produce":
        print(f"Unknown TXN_MODE '{txn_mode}' (expected 'produce' or 'eos'). "
              "Aborting.", file=sys.stderr)
        sys.exit(2)

    if limit_rps is None:
        if num_messages > 0:
            print(f"Producing {num_messages} messages at max rate")
        else:
            print(f"Producing messages at max rate for {test_duration_s} seconds")
    else:
        print(f"Producing {num_messages} messages at {limit_rps} msg/s (total)")

    metrics.start_collecting(interval_s=1)
    print(f"Running transactional producer performance test {version_str} "
          f"(TXN_MODE={txn_mode})...")
    print_configuration(producer_config(bootstrap_servers, f"{transactional_id}-0"))

    # Only the destination topic is (re)created here. The EOS source topic is
    # seeded below when KAFKA_BIN is set (canonical), or assumed pre-populated
    # otherwise (see the module header).
    if create_topic:
        recreate_topic(bootstrap_servers, topic_name,
                       sasl_config_from_env(for_v2=True), partitions)

    # Canonical EOS source-topic seeding: with KAFKA_BIN set, fill SOURCE_TOPIC
    # via Kafka's standard kafka-producer-perf-test.sh (a Java producer) before
    # the measured interval — the same mechanism the consumer perf tests use.
    # Seed-then-run so the source is fully populated before the clock starts.
    if eos_mode and kafka_bin:
        spawn_seed_producer(bootstrap_servers, seed_record_count())

    if warmup_s > 0 and not run_warmup(bootstrap_servers):
        # Fail the run before it measures, as the native harnesses do.
        metrics.stop_collecting()
        print("Run FAILED (see the ERROR lines above)")
        sys.exit(1)

    # === MEASURED INTERVAL ===
    metrics.measurement_start_ms = now_ms()
    measured_start_ns = now_ns()
    _eos_note_progress()
    print(f"Starting measured interval at {metrics.measurement_start_ms} ms: "
          f"{datetime.datetime.now(tz=datetime.timezone.utc)}")

    # Split the total rate / message target across producers. In produce mode
    # with a message target, producers whose share is 0 are not started (0 means
    # "run for the duration" to the workers). In EOS mode all producers start:
    # the message target is one global processed-record counter shared by every
    # worker, not a per-producer share. The per-producer rate is an exact float
    # share, so the producers' rates sum to LIMIT_RPS.
    if num_messages > 0 and not eos_mode:
        shares = _producer_shares(num_messages, num_transactional_producers)
        producer_ids = [k for k in range(num_transactional_producers) if shares[k] > 0]
    else:
        shares = [0] * num_transactional_producers
        producer_ids = list(range(num_transactional_producers))
    per_producer_rps = limit_rps / num_transactional_producers if limit_rps else 0.0

    if run_async:
        # Async transaction API: one asyncio task per producer (awaited control
        # ops + async sends). Exercises the async drain-before-control-ops path.
        asyncio.run(_amain(bootstrap_servers, measured_start_ns,
                           producer_ids, shares, per_producer_rps))
    else:
        worker = run_eos_producer if eos_mode else run_producer
        threads = []
        for k in producer_ids:
            t = Thread(target=worker,
                       args=(k, bootstrap_servers, measured_start_ns,
                             shares[k], per_producer_rps),
                       name=f"txn-producer-{k}")
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

    metrics.measurement_end_ms = now_ms()
    measured_secs = (now_ns() - measured_start_ns) / 1e9

    if run_capped:
        # The shortfall does not fail the run: results.json carries the real
        # numbers and the driver's report flags the missed target rate.
        sent = eos_processed_records if eos_mode else records_sent_total
        print(f"capped: sent {sent} of {num_messages} records in {measured_secs:.2f} s "
              f"(TEST_DURATION_SECONDS + {COUNTED_RUN_CAP_SLACK_S} s)")

    if verified != completed_messages and not terminating:
        mark_run_failed(f"Verified messages {verified} does not match committed "
                        f"messages {completed_messages}")
    if error_aborted_transactions > 0:
        # As the Java harness: a run whose commits failed does not pass.
        mark_run_failed(f"{error_aborted_transactions} transaction(s) aborted on an "
                        "error, not by ABORT_RATE (see above)")

    latency_budget_exceeded = print_summary(measured_secs)

    if not terminating:
        print("Performing garbage collection...")
        gc.collect()
    print("Waiting for final metrics collection...")
    if not terminating:
        time.sleep(POST_TEST_AWAIT_SECONDS)
    metrics.stop_collecting()
    print("Done")
    if run_failed:
        print("Run FAILED (see the ERROR lines above)")
    sys.exit(1 if (latency_budget_exceeded or run_failed) else 0)


def signal_handler(sig, frame):
    global terminating
    os.write(sys.stdout.fileno(), b"Termination signal received, shutting down...\n")
    terminating = True


# --------------------------------------------------------------------------
# In-suite pytest smoke test (short, asserted, Kafka test server). Mirrors
# producer_performance_test.py's test_producer_e2e_latency: re-invokes this
# script as a subprocess with a short window, asserting a clean run.
# --------------------------------------------------------------------------
def test_transactional_producer_e2e_latency(kafka_broker):
    import subprocess as _sp

    topic = "txn-producer-perf-smoke"
    # The cluster sets transaction.state.log.replication.factor=1, so a
    # single-node transactional producer works.
    kafka_broker.create_topic(topic, partitions=4)

    env = dict(os.environ)
    env.update({
        "BOOTSTRAP_SERVERS": kafka_broker.bootstrap_servers,
        "TOPIC_NAME": topic,
        "CLIENT_VERSION": "3",
        "TXN_MODE": "produce",
        "WARMUP_SECONDS": "0",
        "TEST_DURATION_SECONDS": "10",
        "LIMIT_RPS": "100",
        "VALUE_SIZE": "2048",
        "RECORDS_PER_TRANSACTION": "10",
        # Per-record latency in produce mode is dominated by transaction-fill
        # time; leave the p99 budget disabled in-suite (0), like the Rust test.
        "P99_LIMIT_MS": os.getenv("P99_LIMIT_MS", "0"),
        "DO_VERIFY": "False",
        # The fixture already created the topic; skip the delete+recreate.
        "CREATE_TOPIC": "False",
    })

    proc = _sp.run(
        [sys.executable, os.path.abspath(__file__)],
        env=env, cwd=os.path.dirname(os.path.abspath(__file__)),
        timeout=180, capture_output=True, text=True)
    print(proc.stdout)
    print(proc.stderr, file=sys.stderr)
    assert proc.returncode == 0, (
        f"transactional producer perf run failed (rc={proc.returncode}); "
        "see output above")


if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    main()
