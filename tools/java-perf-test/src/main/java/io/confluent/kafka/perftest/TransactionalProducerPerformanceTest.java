// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package io.confluent.kafka.perftest;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Transactional producer performance test ({@code TXN_MODE=produce} / {@code TXN_MODE=eos}).
 *
 * Sibling of {@link ProducerPerformanceTest}, driving the transactional
 * producer API. It shares the configuration contract, message shape and
 * metrics-file schema (metrics.jsonl / results.json, via {@link
 * TransactionalMetrics}) of the sibling transactional producer performance
 * tests (rust/tests/performance/transactional_producer_perf_test.rs and
 * c/tests/transactional_producer_perf_test.c) so results are
 * comparable across implementations.
 *
 * <p>Two modes selected by {@code TXN_MODE}:
 * <ul>
 *   <li>{@code produce} — per producer thread: {@code beginTransaction}
 *   -> {@code send} x RECORDS_PER_TRANSACTION -> {@code commitTransaction} (or
 *   {@code abortTransaction} per the deterministic abort rule);</li>
 *   <li>{@code eos} — a read-process-write (exactly-once) pipeline:
 *   {@code poll} up to {@code max.poll.records} (= RECORDS_PER_TRANSACTION) from
 *   {@code SOURCE_TOPIC} -> {@code beginTransaction} -> produce each transformed
 *   (identity/echo) record to {@code TOPIC_NAME} ->
 *   {@code sendOffsetsToTransaction} (last-consumed-offset + 1 per partition,
 *   with {@code consumer.groupMetadata()}) -> {@code commitTransaction} (or
 *   {@code abortTransaction}). An empty poll is skipped (no empty transaction).
 *   With a message target ({@code NUM_MESSAGES}, also set by {@code LIMIT_RPS})
 *   the bound is the TOTAL number of source records processed across all
 *   producers (one shared counter); each worker stops at a transaction boundary
 *   once it is reached, and the run fails (source exhausted) if no producer
 *   polls a record for {@link #EOS_IDLE_TIMEOUT_NS 30 s} before then. Without a target the run is bounded by
 *   {@code TEST_DURATION_SECONDS}.</li>
 * </ul>
 * Aborted transactions still produce their records before aborting; their
 * records count toward neither throughput nor latency, and in EOS mode their
 * consumed offsets are NOT committed and the consumer is NOT sought back (a
 * benchmark simplification vs. a real EOS app).
 *
 * <p>Failure handling (both modes): a {@code send} that is rejected inside a
 * transaction (throws, or its future has already failed before commit is
 * attempted) aborts that transaction without sending offsets or committing; it
 * counts as an aborted transaction (+ the records attempted) and fails the run.
 * A {@code commitTransaction} that fails with an abortable error (or a failed
 * {@code sendOffsetsToTransaction}) is aborted and counted the same way, and also
 * fails the run: every such error-driven abort is counted apart from the
 * {@code ABORT_RATE} ones ({@code error_aborted_transactions} in results.json). A
 * transactional call that times out is retried, as {@code KafkaProducer} allows
 * nothing else after a timeout; a fatal error (fenced, out-of-order sequence,
 * authorization, unsupported version) fails the worker. A failed warmup fails
 * the run before it is measured. The measured clock
 * starts once every producer is created and initialized (and, in EOS mode, its
 * consumer subscribed). Rate limiting: each of the N producers is paced at
 * {@code LIMIT_RPS / N} msg/s (exact, as a floating-point rate), so the
 * per-producer rates sum to {@code LIMIT_RPS}. Pacing sleeps only at a
 * transaction boundary (immediately before {@code beginTransaction}), never inside
 * an open transaction. A counted run (a message target) also stops, at a
 * transaction boundary, once the measured interval reaches
 * {@code TEST_DURATION_SECONDS} + 10 s; it then prints a {@code capped:} line and
 * still writes results.json with the measured numbers, without failing.
 *
 * <p>Latency (both modes, {@code System.nanoTime()} stamps; avg/min/max exact,
 * percentiles from 1 ms buckets): per-record latency = a record's {@code send()} ->
 * the moment its transaction's commit completes (committed txns only).
 * Per-transaction commit latency = {@code beginTransaction} ->
 * {@code commitTransaction} completes. Per-transaction abort latency =
 * {@code beginTransaction} -> {@code abortTransaction} completes
 * (deterministic-abort path only; symmetric with commit latency), emitted as
 * {@code abort_latency_ms} in results.json and an {@code abort_latency} bucket
 * per metrics.jsonl window.
 *
 * <p>EOS source seeding: the EOS throughput ceiling is
 * {@code min(source-produce-rate, txn-process-rate)}, so {@code SOURCE_TOPIC} must
 * hold enough records for the whole measured window or the consumer starves. The
 * CANONICAL mechanism — identical across all four transactional harnesses (Rust /
 * librdkafka-C / Java / Python) — is to spawn Kafka's standard
 * {@code kafka-producer-perf-test.sh} (a plain Java producer) from
 * {@code $KAFKA_BIN} BEFORE the measured interval, exactly as the consumer-perf
 * harnesses seed their input ({@code rust/consumer-perf/src/main.rs} {@code spawn_producer},
 * {@code python/test/performance/consumer_performance_test.py}). It runs
 * at peak ({@code --throughput -1}) by default with {@code --num-records} sized to
 * cover the window ({@code SEED_COUNT}/{@code SEED_THROUGHPUT} override), forwarding
 * SASL via a {@code --producer.config} properties file. Seed-then-run: the harness
 * waits for the seeder to finish. When {@code KAFKA_BIN} is unset the source is
 * assumed externally pre-populated (this Java harness has no in-suite broker). The
 * consumer never hangs on an under-fed source: the poll is bounded
 * ({@link #EOS_POLL_TIMEOUT}) and an empty poll is skipped rather than opening an
 * empty transaction.
 *
 * <p>KIP-848: all consumers across the transactional perf
 * harnesses (Rust / librdkafka-C / Java / Python) run on the KIP-848 consumer
 * group protocol; the EOS consumer here sets {@code group.protocol=consumer}.
 * Requires a KIP-848-capable broker (Kafka 4.x).
 *
 * <p>Configuration via environment variables (same as {@link
 * ProducerPerformanceTest}) plus the transaction knobs
 * {@code RECORDS_PER_TRANSACTION} (default 100), {@code ABORT_RATE} (default
 * 0.0), {@code NUM_TRANSACTIONAL_PRODUCERS} (default 1), {@code TRANSACTIONAL_ID}
 * (default {@code perf-txn}), {@code TXN_MODE} (default {@code produce}) and, for
 * EOS, {@code SOURCE_TOPIC} (required) plus {@code GROUP_ID} (default
 * {@code <TRANSACTIONAL_ID>-eos-consumer}, shared across producers) and the
 * canonical seeding knobs {@code KAFKA_BIN} (dir with
 * {@code kafka-producer-perf-test.sh}; set => self-seed {@code SOURCE_TOPIC}),
 * {@code SEED_THROUGHPUT} (seed {@code --throughput}, default {@code -1} = peak)
 * and {@code SEED_COUNT} (seed {@code --num-records}, default sized to the
 * window). All producers' consumers share ONE group id so the coordinator divides
 * the source partitions among them (canonical EOS scaling). {@code enable.idempotence} and
 * {@code acks=all} are forced on (required for transactions);
 * {@code enable.auto.commit} is forced false on the consumer.
 *
 * <p>This harness is bundled in the same shadowJar as {@link
 * ProducerPerformanceTest}; run it with
 * {@code java -cp build/libs/java-perf-test-all.jar
 * io.confluent.kafka.perftest.TransactionalProducerPerformanceTest}.
 *
 * <p>NOTE: unlike {@link ProducerPerformanceTest}, this Phase-1 harness does not
 * implement the optional {@code VERIFY_CONSUMED} consumer-side verification;
 * verification is limited to per-record {@code RecordMetadata} on the committed
 * path.
 */
public class TransactionalProducerPerformanceTest {

    // --- Mutable state (shared across producer threads) ----------------------
    private static volatile boolean terminating = false;
    // Counted down by exit(): releases the shutdown hook, which on SIGINT /
    // SIGTERM waits for main to write results.json (see installSignalHandler).
    private static final CountDownLatch MAIN_DONE = new CountDownLatch(1);
    // How long that hook waits: under the 30 s `cargo xtask perf-cloud` leaves
    // between its SIGINT and SIGKILL.
    private static final int SHUTDOWN_WAIT_SECONDS = 25;
    // Workers count it down once set up (producer created, initTransactions,
    // EOS consumer subscribed) or failed; main then starts the measured clock
    // (measuredStartNs) and opens START_GATE. Set before the workers start.
    private static CountDownLatch workersReady;
    private static final CountDownLatch START_GATE = new CountDownLatch(1);
    private static volatile long measuredStartNs;
    private static final AtomicLong completedMessages = new AtomicLong(0); // committed records
    private static final AtomicLong verified = new AtomicLong(0);
    private static final AtomicLong committedTransactions = new AtomicLong(0);
    private static final AtomicLong abortedTransactions = new AtomicLong(0);
    private static final AtomicLong abortedRecords = new AtomicLong(0);
    // Aborts forced by an error (a rejected send, a failed sendOffsetsToTransaction
    // or commitTransaction), included in abortedTransactions; any fails the run.
    private static final AtomicLong errorAbortedTransactions = new AtomicLong(0);

    // Summary histograms + running totals, guarded by HIST_LOCK (written by all
    // producer threads; contention is low — once per committed record / txn).
    // The totals and extremes are exact ns (System.nanoTime stamps), kept
    // outside the 1 ms histograms so avg/min/max are never bucket indices.
    private static final Object HIST_LOCK = new Object();
    private static long totalLatencyNs = 0;
    private static long minLatencyNs = Long.MAX_VALUE;
    private static long maxLatencyNs = 0;
    private static long totalCommitLatencyNs = 0;
    private static long minCommitLatencyNs = Long.MAX_VALUE;
    private static long maxCommitLatencyNs = 0;
    private static long totalAbortLatencyNs = 0;
    private static long minAbortLatencyNs = Long.MAX_VALUE;
    private static long maxAbortLatencyNs = 0;

    // --- Config from env -----------------------------------------------------
    private static final int KEY_SIZE = envInt("KEY_SIZE", 0);
    private static final int VALUE_SIZE = envInt("VALUE_SIZE", 2048);
    private static final int MESSAGE_SIZE = KEY_SIZE + VALUE_SIZE;
    private static final String TOPIC_NAME = envOr("TOPIC_NAME", "test-topic");
    private static final long LIMIT_RPS = envLong("LIMIT_RPS", 0);
    private static final int WARMUP_SECONDS = envInt("WARMUP_SECONDS", 120);
    private static final int TEST_DURATION_SECONDS = envInt("TEST_DURATION_SECONDS", 600);
    // When rate-limited, the run is bounded by rps x duration (matches the C,
    // Rust and Python transactional perf tests).
    private static final long NUM_MESSAGES = LIMIT_RPS > 0
        ? LIMIT_RPS * TEST_DURATION_SECONDS
        : envLong("NUM_MESSAGES", 0);
    // A counted run (NUM_MESSAGES > 0) also stops once the measured interval
    // reaches TEST_DURATION_SECONDS + this grace, checked only at transaction
    // boundaries (a transaction is never split). The shortfall is reported
    // (`capped:`), not failed.
    private static final int COUNTED_RUN_GRACE_SECONDS = 10;
    private static final long COUNTED_RUN_CAP_NS =
        (TEST_DURATION_SECONDS + COUNTED_RUN_GRACE_SECONDS) * 1_000_000_000L;
    private static final boolean DO_VERIFY = envBool("DO_VERIFY", true);
    private static final boolean CREATE_TOPIC = envBool("CREATE_TOPIC", true);
    private static final int PARTITIONS = envInt("PARTITIONS", -1);
    private static final long P99_LIMIT_MS = envLong("P99_LIMIT_MS", 0);
    private static final String RESULTS_FILE = envOr("RESULTS_FILE", "results.json");
    private static final int MAX_LATENCY_MS = 10_000;
    private static final int POST_TEST_AWAIT_SECONDS = 10;
    private static final long[] latencyHist = new long[MAX_LATENCY_MS + 2];
    private static final long[] commitLatencyHist = new long[MAX_LATENCY_MS + 2];
    private static final long[] abortLatencyHist = new long[MAX_LATENCY_MS + 2];
    private static boolean latencyBudgetExceeded = false;
    // Set when results.json could not be written; fails the run.
    private static boolean resultsWriteFailed = false;
    // Set when a producer worker fails (client creation, initTransactions,
    // beginTransaction, an unexpected exception), a send is rejected inside a
    // transaction, or the EOS idle safety net fires; fails the run.
    private static final AtomicBoolean workerFailed = new AtomicBoolean(false);
    // Set when the verified count disagrees with the committed count on a run
    // that was not interrupted; fails the run (results.json is still written).
    private static boolean countMismatch = false;
    // Set by a counted-run worker that stopped at the time cap
    // (COUNTED_RUN_CAP_NS); reported with a `capped:` line, not a failure.
    private static final AtomicBoolean timeCapped = new AtomicBoolean(false);
    // Produce mode: records sent (committed, aborted or rejected) across all
    // producers, for the `capped:` line. EOS mode reports eosProcessed.
    private static final AtomicLong producedRecords = new AtomicLong(0);
    // EOS count mode: TOTAL source records processed (committed, aborted or
    // failed transactions) across all producers, compared against NUM_MESSAGES.
    private static final AtomicLong eosProcessed = new AtomicLong(0);
    // When any EOS producer last polled a record (System.nanoTime). The idle
    // safety net watches this shared value rather than a worker's own polls, so
    // a producer that owns no source partitions cannot fail a run the others are
    // still making progress on.
    private static final AtomicLong eosLastRecordsNs = new AtomicLong(0);

    // --- Transaction knobs ---
    private static final long RECORDS_PER_TRANSACTION = Math.max(1, envLong("RECORDS_PER_TRANSACTION", 100));
    private static final double ABORT_RATE = Math.min(1.0, Math.max(0.0, envDouble("ABORT_RATE", 0.0)));
    // Attempts of a transactional call that times out (each up to max.block.ms):
    // KafkaProducer allows only retrying the same call after a timeout.
    private static final int TXN_CALL_ATTEMPTS = 3;
    private static final int NUM_TRANSACTIONAL_PRODUCERS = Math.max(1, envInt("NUM_TRANSACTIONAL_PRODUCERS", 1));
    private static final String TRANSACTIONAL_ID = envOr("TRANSACTIONAL_ID", "perf-txn");
    private static final String TXN_MODE = envOr("TXN_MODE", "produce");

    // --- EOS-mode knobs (TXN_MODE=eos) ---
    private static final boolean EOS_MODE = "eos".equals(TXN_MODE);
    // Input topic consumed/transformed in EOS mode (required when TXN_MODE=eos).
    // Seeded via the canonical KAFKA_BIN -> kafka-producer-perf-test.sh path when
    // KAFKA_BIN is set; otherwise assumed externally pre-populated (see the header).
    private static final String SOURCE_TOPIC = System.getenv("SOURCE_TOPIC");
    // EOS canonical seeding: dir containing kafka-producer-perf-test.sh. When set,
    // the harness spawns that standard Java producer BEFORE the measured interval
    // to fill SOURCE_TOPIC (the same mechanism the consumer-perf harnesses use).
    // Unset => no self-spawn (SOURCE_TOPIC assumed pre-populated).
    private static final String KAFKA_BIN = System.getenv("KAFKA_BIN");
    // Seed producer --throughput (-1 = peak/unbounded, the default). A positive
    // value caps the seed rate and is used to size SEED_COUNT.
    private static final long SEED_THROUGHPUT = envLong("SEED_THROUGHPUT", -1);
    // Seed producer --num-records. 0 => sized to cover the whole measured window
    // (see seedRecordCount).
    private static final long SEED_COUNT = envLong("SEED_COUNT", 0);
    // Consumer group id shared across all producers' consumers, so the group
    // coordinator divides the source partitions among them (canonical EOS scaling).
    private static final String GROUP_ID = envOr("GROUP_ID", TRANSACTIONAL_ID + "-eos-consumer");
    // Per-poll timeout: bounds consumer.poll so a run with no source data cannot
    // block forever.
    private static final Duration EOS_POLL_TIMEOUT = Duration.ofMillis(500);
    // EOS count mode: a worker that polls no records for this long while the
    // shared counter is still below NUM_MESSAGES gives up and fails the run
    // (the source was exhausted before the target was reached).
    private static final long EOS_IDLE_TIMEOUT_NS = 30_000_000_000L;

    public static void main(String[] args) throws Exception {
        installSignalHandler();

        // Two modes: `produce` and `eos`. `eos` requires a
        // SOURCE_TOPIC; any other value is rejected.
        if (EOS_MODE) {
            if (SOURCE_TOPIC == null || SOURCE_TOPIC.isEmpty()) {
                System.err.println(
                    "TXN_MODE=eos requires SOURCE_TOPIC (the input topic to consume from). Aborting.");
                exit(2);
            }
        } else if (!"produce".equals(TXN_MODE)) {
            System.err.println("Unknown TXN_MODE '" + TXN_MODE + "' (expected 'produce' or 'eos'). Aborting.");
            exit(2);
        }

        if (LIMIT_RPS == 0) {
            if (NUM_MESSAGES > 0) {
                System.out.println("Producing " + NUM_MESSAGES + " messages at max rate");
            } else {
                System.out.println("Producing messages at max rate for " + TEST_DURATION_SECONDS + " seconds");
            }
        } else {
            System.out.println("Producing " + NUM_MESSAGES + " messages at " + LIMIT_RPS + " msg/s (total)");
        }

        TransactionalMetrics metrics = new TransactionalMetrics();
        metrics.startCollecting(1);

        System.out.println("Running transactional producer performance test java "
            + "(kafka-clients, TXN_MODE=" + TXN_MODE + ")...");

        Properties baseConf = configurationFromEnv();
        printConfiguration(baseConf);

        if (CREATE_TOPIC) {
            recreateTopic(baseConf, TOPIC_NAME, PARTITIONS);
        }

        // Pre-generate messages, shared across producers.
        final List<KeyValue> generated = generateMessages(10_000, KEY_SIZE, VALUE_SIZE);

        // === WARMUP === (single producer, a few single-record transactions).
        // A failed warmup fails the run before it is measured.
        if (WARMUP_SECONDS > 0 && !runWarmup(baseConf, generated)) {
            System.err.println("Warmup failed; the run is not measured");
            exit(1);
        }

        // === EOS: seed SOURCE_TOPIC BEFORE the measured clock (canonical KAFKA_BIN
        // path). Runs the standard Java producer to completion so the source is
        // filled; without KAFKA_BIN, SOURCE_TOPIC is assumed externally pre-populated.
        if (EOS_MODE) {
            if (KAFKA_BIN != null && !KAFKA_BIN.isEmpty()) {
                spawnSeedProducer(baseConf, seedRecordCount());
            } else {
                System.out.println("Assuming SOURCE_TOPIC '" + SOURCE_TOPIC
                    + "' is externally pre-populated (set KAFKA_BIN to self-seed "
                    + "via kafka-producer-perf-test.sh)");
            }
        }

        // Split the total rate across producers as an exact floating-point
        // share, so the per-producer rates sum to LIMIT_RPS (0 = unlimited).
        final double perProducerRps = LIMIT_RPS > 0 ? (double) LIMIT_RPS / NUM_TRANSACTIONAL_PRODUCERS : 0.0;
        // Produce mode splits the message target across producers: the first
        // NUM_MESSAGES % NUM_TRANSACTIONAL_PRODUCERS get one extra record so the
        // shares sum to NUM_MESSAGES; a producer whose share is 0 (fewer
        // messages than producers) is not started, since 0 means "run for the
        // duration" to the worker. EOS mode starts every producer: its bound is
        // the global eosProcessed counter against NUM_MESSAGES.
        final long shareBase = NUM_MESSAGES > 0 ? NUM_MESSAGES / NUM_TRANSACTIONAL_PRODUCERS : 0;
        final long shareExtra = NUM_MESSAGES > 0 ? NUM_MESSAGES % NUM_TRANSACTIONAL_PRODUCERS : 0;

        List<Thread> threads = new ArrayList<>();
        for (int k = 0; k < NUM_TRANSACTIONAL_PRODUCERS; k++) {
            final int index = k;
            final long perProducerNumMessages = shareBase + (k < shareExtra ? 1 : 0);
            if (!EOS_MODE && NUM_MESSAGES > 0 && perProducerNumMessages == 0) {
                continue;
            }
            Runnable body = EOS_MODE
                ? () -> runEosProducer(index, baseConf, metrics, perProducerRps)
                : () -> runProducer(index, baseConf, generated, metrics,
                    perProducerNumMessages, perProducerRps);
            threads.add(new Thread(body, "txn-producer-" + k));
        }
        // The clock starts after every producer is created and initialized
        // (and, in EOS mode, its consumer subscribed), as in the Rust harness.
        workersReady = new CountDownLatch(threads.size());
        for (Thread t : threads) {
            t.start();
        }
        workersReady.await();

        // === MEASURED INTERVAL ===
        long beforeMs = System.currentTimeMillis();
        measuredStartNs = System.nanoTime();
        eosLastRecordsNs.set(measuredStartNs);
        metrics.measurementStartMs = beforeMs;
        System.out.println("Starting measured interval at " + beforeMs + " ms");
        START_GATE.countDown();
        for (Thread t : threads) {
            t.join();
        }

        long afterMs = System.currentTimeMillis();
        // Elapsed time from the monotonic clock; the wall-clock stamps only mark
        // the measured windows in metrics.jsonl.
        long elapsedNs = System.nanoTime() - measuredStartNs;
        metrics.measurementEndMs = afterMs;

        // A counted run that hit the time cap: report the shortfall (the
        // driver's report flags a client below its target rate); not a failure.
        if (timeCapped.get()) {
            long sent = EOS_MODE ? eosProcessed.get() : producedRecords.get();
            System.out.println(String.format(Locale.ROOT,
                "capped: sent %d of %d records in %.2f s (TEST_DURATION_SECONDS + %d s)",
                sent, NUM_MESSAGES, elapsedNs / 1e9, COUNTED_RUN_GRACE_SECONDS));
        }

        long committed = completedMessages.get();
        long verifiedCount = verified.get();
        // A count mismatch fails the run (unless it was interrupted), but the
        // summary below is still written.
        if (verifiedCount != committed && !terminating) {
            System.err.println("Verified messages " + verifiedCount
                + " does not match committed messages " + committed);
            countMismatch = true;
        }

        double durationS = elapsedNs / 1e9;
        double rate = durationS > 0 ? committed / durationS : 0.0;
        double mibRate = durationS > 0 ? (committed * (double) MESSAGE_SIZE) / (1024.0 * 1024.0) / durationS : 0.0;
        double txnRate = durationS > 0 ? committedTransactions.get() / durationS : 0.0;
        // Exact avg / min / max (ms as a float) from the ns totals and
        // extremes, never from histogram bucket indices.
        double avgLatencyMs = committed == 0 ? 0 : totalLatencyNs / 1e6 / committed;
        double minLatencyMs = committed == 0 ? 0 : minLatencyNs / 1e6;
        double maxLatencyMs = committed == 0 ? 0 : maxLatencyNs / 1e6;
        long committedTxns = committedTransactions.get();
        double avgCommitMs = committedTxns == 0 ? 0 : totalCommitLatencyNs / 1e6 / committedTxns;
        double minCommitMs = committedTxns == 0 ? 0 : minCommitLatencyNs / 1e6;
        double maxCommitMs = committedTxns == 0 ? 0 : maxCommitLatencyNs / 1e6;
        // Abort-latency summary is over the deterministic-abort samples actually
        // recorded (the abortLatencyHist count), which may be fewer than the
        // global abortedTransactions if any abort was error-driven.
        long abortSamples = 0;
        for (long c : abortLatencyHist) abortSamples += c;
        double avgAbortMs = abortSamples == 0 ? 0 : totalAbortLatencyNs / 1e6 / abortSamples;
        double minAbortMs = abortSamples == 0 ? 0 : minAbortLatencyNs / 1e6;
        double maxAbortMs = abortSamples == 0 ? 0 : maxAbortLatencyNs / 1e6;
        long p99Ms = percentileFromHist(latencyHist, 0.99);

        double avgCpu = metrics.getAverageCpu();
        double avgRssKib = metrics.getAverageRss() / 1024.0;

        System.out.println();
        System.out.println("Duration: " + (elapsedNs / 1_000_000L) + " ms");
        System.out.println("Average CPU: " + String.format("%.2f %%", avgCpu));
        System.out.println("Average RSS: " + String.format("%.2f KiB", avgRssKib));
        System.out.println("CPU efficiency: " + String.format("%.2f msg/(s * 1%% CPU)",
            rate / (avgCpu > 0 ? avgCpu : 1.0)));
        System.out.println("Memory efficiency: " + String.format("%.2f msg/(s * KB RSS)",
            rate / (avgRssKib > 0 ? avgRssKib : 1.0)));
        System.out.println("Committed transactions: " + committedTxns);
        System.out.println("Aborted transactions: " + abortedTransactions.get());
        System.out.println("Aborted records: " + abortedRecords.get());
        System.out.println("Error-driven aborted transactions: " + errorAbortedTransactions.get());
        System.out.println("Committed records: " + committed);
        System.out.println("Average rate msg/s: " + String.format("%.2f msg/s", rate));
        System.out.println("Average rate MiB/s: " + String.format("%.2f MiB/s", mibRate));
        System.out.println("Transactions/s: " + String.format("%.2f", txnRate));
        System.out.println("Average per-record latency: " + String.format("%.2f ms", avgLatencyMs));
        System.out.println("Max per-record latency: " + String.format("%.2f ms", maxLatencyMs));
        System.out.println("p99 per-record latency: " + p99Ms + " ms");
        System.out.println("Average commit latency: " + String.format("%.2f ms", avgCommitMs));
        System.out.println("p99 commit latency: " + percentileFromHist(commitLatencyHist, 0.99) + " ms");
        System.out.println("Average abort latency: " + String.format("%.2f ms", avgAbortMs));
        System.out.println("p99 abort latency: " + percentileFromHist(abortLatencyHist, 0.99) + " ms");
        if (P99_LIMIT_MS > 0 && p99Ms > P99_LIMIT_MS && !terminating) {
            System.err.println("p99 per-record latency " + p99Ms + " ms exceeds " + P99_LIMIT_MS + " ms budget");
            latencyBudgetExceeded = true;
        }

        // Machine-readable summary (same file/keys/latency_ms shape as the sibling
        // tests) plus the transaction-specific fields. client = "java-txn".
        // min / avg / max are exact (ms as a float); the percentiles are 1 ms
        // bucket indices.
        Map<String, Object> latency = new LinkedHashMap<>();
        latency.put("min", Math.round(minLatencyMs * 100.0) / 100.0);
        latency.put("avg", Math.round(avgLatencyMs * 100.0) / 100.0);
        latency.put("p50", percentileFromHist(latencyHist, 0.50));
        latency.put("p90", percentileFromHist(latencyHist, 0.90));
        latency.put("p95", percentileFromHist(latencyHist, 0.95));
        latency.put("p99", p99Ms);
        latency.put("p999", percentileFromHist(latencyHist, 0.999));
        latency.put("max", Math.round(maxLatencyMs * 100.0) / 100.0);
        Map<String, Object> commitLatency = new LinkedHashMap<>();
        commitLatency.put("min", Math.round(minCommitMs * 100.0) / 100.0);
        commitLatency.put("avg", Math.round(avgCommitMs * 100.0) / 100.0);
        commitLatency.put("p50", percentileFromHist(commitLatencyHist, 0.50));
        commitLatency.put("p90", percentileFromHist(commitLatencyHist, 0.90));
        commitLatency.put("p95", percentileFromHist(commitLatencyHist, 0.95));
        commitLatency.put("p99", percentileFromHist(commitLatencyHist, 0.99));
        commitLatency.put("p999", percentileFromHist(commitLatencyHist, 0.999));
        commitLatency.put("max", Math.round(maxCommitMs * 100.0) / 100.0);
        Map<String, Object> abortLatency = new LinkedHashMap<>();
        abortLatency.put("min", Math.round(minAbortMs * 100.0) / 100.0);
        abortLatency.put("avg", Math.round(avgAbortMs * 100.0) / 100.0);
        abortLatency.put("p50", percentileFromHist(abortLatencyHist, 0.50));
        abortLatency.put("p90", percentileFromHist(abortLatencyHist, 0.90));
        abortLatency.put("p95", percentileFromHist(abortLatencyHist, 0.95));
        abortLatency.put("p99", percentileFromHist(abortLatencyHist, 0.99));
        abortLatency.put("p999", percentileFromHist(abortLatencyHist, 0.999));
        abortLatency.put("max", Math.round(maxAbortMs * 100.0) / 100.0);
        Map<String, Object> results = new LinkedHashMap<>();
        results.put("test", "producer");
        results.put("client", "java-txn");
        results.put("topic", TOPIC_NAME);
        results.put("messages_measured", committed);
        results.put("duration_s", Math.round(durationS * 100.0) / 100.0);
        results.put("throughput_msg_s", Math.round(rate * 100.0) / 100.0);
        results.put("throughput_mib_s", Math.round(mibRate * 100.0) / 100.0);
        results.put("committed_transactions", committedTxns);
        results.put("aborted_transactions", abortedTransactions.get());
        results.put("aborted_records", abortedRecords.get());
        results.put("error_aborted_transactions", errorAbortedTransactions.get());
        results.put("transactions_per_s", Math.round(txnRate * 100.0) / 100.0);
        results.put("latency_ms", latency);
        results.put("commit_latency_ms", commitLatency);
        results.put("abort_latency_ms", abortLatency);
        results.put("cpu_avg_pct", Math.round(avgCpu * 100.0) / 100.0);
        results.put("rss_avg_kib", Math.round(avgRssKib * 100.0) / 100.0);
        try {
            new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(new File(RESULTS_FILE), results);
            System.out.println("Results summary written to: " + RESULTS_FILE);
        } catch (IOException e) {
            System.err.println("Failed to write " + RESULTS_FILE + ": " + e);
            // The machine-readable summary is the run's primary artifact:
            // fail the run rather than exit 0 without it.
            resultsWriteFailed = true;
        }

        if (!terminating) {
            System.out.println("Performing garbage collection...");
            System.gc();
        }
        System.out.println("Waiting for final metrics collection...");
        if (!terminating) {
            try {
                Thread.sleep(POST_TEST_AWAIT_SECONDS * 1000L);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        metrics.stopCollecting();
        System.out.println("Done");

        if (workerFailed.get()) {
            System.err.println("One or more transactional producer workers failed (see above)");
        }
        long errorAborts = errorAbortedTransactions.get();
        if (errorAborts > 0) {
            System.err.println(errorAborts + " transaction(s) aborted on an error, not by ABORT_RATE (see above)");
        }
        exit((latencyBudgetExceeded || resultsWriteFailed || countMismatch || workerFailed.get()
            || errorAborts > 0) ? 1 : 0);
    }

    // === Per-producer worker =================================================

    private static void runProducer(int index, Properties baseConf, List<KeyValue> generated,
                                    TransactionalMetrics metrics,
                                    long perProducerNumMessages, double perProducerRps) {
        Properties conf = new Properties();
        conf.putAll(baseConf);
        // Unique transactional.id per producer; transactions require idempotence.
        conf.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, TRANSACTIONAL_ID + "-" + index);
        conf.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        conf.put(ProducerConfig.ACKS_CONFIG, "all");

        long txnIndex = 0;
        long recordsSent = 0;
        boolean ready = false;

        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(conf)) {
            producer.initTransactions();
            ready = true;
            long firstMessageNs = awaitMeasuredStart();

            // The duration / count bound is checked at the top of the loop so
            // every path through the body (including the error-path
            // `continue`s) passes through it. It is a transaction boundary, so
            // the counted-run time cap never splits a transaction.
            while (!terminating) {
                if (perProducerNumMessages > 0) {
                    if (recordsSent >= perProducerNumMessages) {
                        // The wait owed for the last transaction's records,
                        // which the next beginTransaction would have taken:
                        // without it a fast client ends a counted run early
                        // and overstates throughput.
                        if (perProducerRps > 0) {
                            paceTo(firstMessageNs, recordsSent, perProducerRps);
                        }
                        break;
                    }
                    if (System.nanoTime() - firstMessageNs >= COUNTED_RUN_CAP_NS) {
                        timeCapped.set(true);
                        break;
                    }
                } else if (System.nanoTime() - firstMessageNs > (long) TEST_DURATION_SECONDS * 1_000_000_000L) {
                    break;
                }

                // Pace only here, before beginTransaction: a sleep inside the
                // open transaction would count toward its commit latency and
                // the latency of the records already sent.
                if (perProducerRps > 0) {
                    paceTo(firstMessageNs, recordsSent, perProducerRps);
                }

                // A counted run's last transaction carries only what is left of
                // this producer's share, so the records sent never exceed it.
                int n = perProducerNumMessages > 0
                    ? (int) Math.min(RECORDS_PER_TRANSACTION, perProducerNumMessages - recordsSent)
                    : (int) RECORDS_PER_TRANSACTION;
                long beginNs = System.nanoTime();
                producer.beginTransaction();

                long[] produceNs = new long[n];
                List<Future<RecordMetadata>> futures = new ArrayList<>(n);
                Exception sendError = null;
                long attempted = 0;
                for (int r = 0; r < n; r++) {
                    KeyValue m = generated.get((int) (recordsSent % generated.size()));
                    produceNs[r] = System.nanoTime();
                    attempted++;
                    try {
                        futures.add(producer.send(new ProducerRecord<>(TOPIC_NAME, m.key, m.value)));
                    } catch (Exception e) {
                        sendError = e;
                    }
                    recordsSent++;
                    producedRecords.incrementAndGet();
                    if (sendError != null) {
                        break;
                    }
                }
                if (sendError == null) {
                    sendError = firstSendFailure(futures);
                }
                if (sendError != null) {
                    // A rejected produce: never commit a transaction that is
                    // missing records. Abort it, count it as an aborted
                    // transaction and fail the run.
                    abortRejectedTransaction(producer, index, sendError, attempted);
                    txnIndex++;
                    continue;
                }

                if (shouldAbort(txnIndex, ABORT_RATE)) {
                    // Aborted transactions STILL produced their N records above;
                    // on abort they count toward neither throughput nor latency.
                    retryOnTimeout("abort_transaction", producer::abortTransaction);
                    abortedTransactions.incrementAndGet();
                    abortedRecords.addAndGet(n);
                    recordAbortLatency(metrics, beginNs, System.nanoTime());
                } else if (commitOrAbort(producer, attempted)) {
                    recordCommitted(metrics, beginNs, System.nanoTime(), futures, produceNs);
                }

                txnIndex++;
            }
        } catch (Exception e) {
            System.err.println("Producer " + index + " failed: " + e.getMessage());
            workerFailed.set(true);
        } finally {
            // A worker that failed before it was ready must not hold up the clock.
            if (!ready) {
                workersReady.countDown();
            }
        }
    }

    // === EOS (read-process-write) per-producer worker ========================

    private static void runEosProducer(int index, Properties baseConf, TransactionalMetrics metrics,
                                       double perProducerRps) {
        Properties pconf = new Properties();
        pconf.putAll(baseConf);
        // Unique transactional.id per producer; transactions require idempotence.
        pconf.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, TRANSACTIONAL_ID + "-" + index);
        pconf.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        pconf.put(ProducerConfig.ACKS_CONFIG, "all");

        Properties cconf = consumerConfigFromEnv(baseConf);

        // Count mode: the bound is the TOTAL number of source records processed
        // across all producers (the shared eosProcessed counter).
        final boolean countMode = NUM_MESSAGES > 0;
        long txnIndex = 0;
        long recordsSent = 0;
        // Consecutive empty polls, to warn (once) that the source is starving the
        // pipeline: the EOS ceiling is min(source-rate,
        // txn-rate), so an under-fed source shows up here, not as a deadlock.
        long consecutiveEmptyPolls = 0;
        boolean starvationWarned = false;
        boolean ready = false;

        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(pconf);
             KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(cconf)) {
            producer.initTransactions();
            consumer.subscribe(Collections.singletonList(SOURCE_TOPIC));
            ready = true;
            long firstMessageNs = awaitMeasuredStart();

            // The duration / count bound is checked at the top of the loop so
            // every path through the body (empty polls and the error-path
            // `continue`s alike) passes through it. It is a transaction
            // boundary, so the counted-run time cap never splits a transaction.
            while (!terminating) {
                if (countMode) {
                    if (eosProcessed.get() >= NUM_MESSAGES) {
                        // This producer's owed wait, as in the produce loop.
                        if (perProducerRps > 0) {
                            paceTo(firstMessageNs, recordsSent, perProducerRps);
                        }
                        break;
                    }
                    if (System.nanoTime() - firstMessageNs >= COUNTED_RUN_CAP_NS) {
                        timeCapped.set(true);
                        break;
                    }
                } else if (System.nanoTime() - firstMessageNs > (long) TEST_DURATION_SECONDS * 1_000_000_000L) {
                    break;
                }

                // --- consume (bounded poll; an empty poll is skipped, never
                // opens an empty transaction, and never blocks forever) ---
                ConsumerRecords<byte[], byte[]> records = consumer.poll(EOS_POLL_TIMEOUT);
                if (records.isEmpty()) {
                    // No source data this round: warn once if the source appears
                    // to be starving the pipeline, then loop (bounded above).
                    consecutiveEmptyPolls++;
                    if (consecutiveEmptyPolls >= 10 && !starvationWarned) {
                        System.err.println("[WARN] EOS source starved: " + consecutiveEmptyPolls
                            + " consecutive empty polls from the source topic -- the source "
                            + "producer is not keeping up (the EOS throughput ceiling is "
                            + "min(source-produce-rate, txn-process-rate)); pre-populate "
                            + "SOURCE_TOPIC with a high-throughput producer");
                        starvationWarned = true;
                    }
                    // Count-mode safety net: a source that stays empty while the
                    // shared target is unmet would otherwise poll forever.
                    if (countMode && System.nanoTime() - eosLastRecordsNs.get() >= EOS_IDLE_TIMEOUT_NS
                            && eosProcessed.get() < NUM_MESSAGES) {
                        System.err.println("[ERROR] EOS producer " + index
                            + ": source exhausted before NUM_MESSAGES was reached (no producer polled a record for "
                            + (EOS_IDLE_TIMEOUT_NS / 1_000_000_000L) + " s; " + eosProcessed.get()
                            + "/" + NUM_MESSAGES + " source records processed)");
                        workerFailed.set(true);
                        break;
                    }
                    continue;
                }
                consecutiveEmptyPolls = 0;
                eosLastRecordsNs.set(System.nanoTime());

                final int polled = records.count();
                try {
                    // Pace only here, before beginTransaction: a sleep inside
                    // the open transaction would count toward its commit
                    // latency and the latency of the records already sent.
                    if (perProducerRps > 0) {
                        paceTo(firstMessageNs, recordsSent, perProducerRps);
                    }

                    long beginNs = System.nanoTime();
                    producer.beginTransaction();

                    long[] produceNs = new long[polled];
                    List<Future<RecordMetadata>> futures = new ArrayList<>(polled);
                    // Standard Kafka EOS offset bookkeeping: commit last-consumed
                    // offset + 1 per TopicPartition.
                    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                    Exception sendError = null;
                    long batch = 0;
                    for (ConsumerRecord<byte[], byte[]> rec : records) {
                        produceNs[(int) batch] = System.nanoTime();
                        batch++;
                        // Transform (identity/echo) and produce to the destination topic.
                        try {
                            futures.add(producer.send(new ProducerRecord<>(TOPIC_NAME, rec.key(), rec.value())));
                        } catch (Exception e) {
                            sendError = e;
                        }

                        TopicPartition tp = new TopicPartition(rec.topic(), rec.partition());
                        long next = rec.offset() + 1;
                        OffsetAndMetadata existing = offsets.get(tp);
                        if (existing == null || next > existing.offset()) {
                            offsets.put(tp, new OffsetAndMetadata(next));
                        }

                        recordsSent++;
                        if (sendError != null) {
                            break;
                        }
                    }
                    if (sendError == null) {
                        sendError = firstSendFailure(futures);
                    }
                    if (sendError != null) {
                        // A rejected produce: do NOT send the offsets or commit
                        // (the source offsets must not advance without their
                        // output). Abort, count it and fail the run.
                        abortRejectedTransaction(producer, index, sendError, batch);
                        txnIndex++;
                        continue;
                    }

                    // Send the consumed offsets to the transaction (offset + 1 per
                    // partition, with the consumer group metadata). On failure, abort
                    // the (dirty) transaction and account it as an error-driven abort
                    // — mirroring the Rust/C/Python EOS paths so the metrics stay
                    // consistent (an error abort contributes no abort-latency sample,
                    // only counters). Without this, the exception would propagate to
                    // the outer catch, leaving the transaction begun-but-unresolved
                    // and uncounted.
                    try {
                        retryOnTimeout("send_offsets_to_transaction",
                            () -> producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata()));
                    } catch (TimeoutException e) {
                        // Still timing out after the retries: the call may yet
                        // complete, so the transaction cannot be aborted.
                        throw e;
                    } catch (Exception e) {
                        System.err.println("send_offsets_to_transaction error: " + e.getMessage());
                        abortQuietly(producer);
                        countErrorAbort(batch);
                        txnIndex++;
                        continue;
                    }

                    if (shouldAbort(txnIndex, ABORT_RATE)) {
                        // Aborted transactions produced+consumed their records; on
                        // abort they count toward neither throughput nor latency, the
                        // consumed offsets are NOT committed, and the consumer is NOT
                        // sought back (a benchmark simplification; a real EOS app
                        // seeks to the committed position).
                        retryOnTimeout("abort_transaction", producer::abortTransaction);
                        abortedTransactions.incrementAndGet();
                        abortedRecords.addAndGet(batch);
                        recordAbortLatency(metrics, beginNs, System.nanoTime());
                    } else if (commitOrAbort(producer, batch)) {
                        recordCommitted(metrics, beginNs, System.nanoTime(), futures, produceNs);
                    }

                    txnIndex++;
                } finally {
                    // The polled batch's transaction is finished (committed,
                    // aborted or failed): count it toward the shared EOS bound.
                    eosProcessed.addAndGet(polled);
                }
            }
        } catch (Exception e) {
            System.err.println("EOS producer " + index + " failed: " + e.getMessage());
            workerFailed.set(true);
        } finally {
            // A worker that failed before it was ready must not hold up the clock.
            if (!ready) {
                workersReady.countDown();
            }
        }
    }

    // === Worker helpers ======================================================

    /**
     * Marks this worker ready and waits for main to start the measured clock;
     * returns its start ({@link System#nanoTime()}).
     */
    private static long awaitMeasuredStart() throws InterruptedException {
        workersReady.countDown();
        START_GATE.await();
        return measuredStartNs;
    }

    /** A transactional producer call, retried by {@link #retryOnTimeout}. */
    private interface TxnCall {
        void run();
    }

    /**
     * Runs {@code call}, retrying it after a {@link TimeoutException} up to
     * {@link #TXN_CALL_ATTEMPTS} times: the call may still be completing, so
     * {@code KafkaProducer} allows only the same call again (another one, such
     * as an abort after a commit timeout, is rejected). The last timeout, or
     * one while terminating, is rethrown.
     */
    private static void retryOnTimeout(String op, TxnCall call) {
        for (int attempt = 1; ; attempt++) {
            try {
                call.run();
                return;
            } catch (TimeoutException e) {
                if (attempt >= TXN_CALL_ATTEMPTS || terminating) {
                    throw e;
                }
                System.err.println(op + " timed out (attempt " + attempt + " of " + TXN_CALL_ATTEMPTS
                    + "), retrying: " + e.getMessage());
            }
        }
    }

    /**
     * An abort forced by an error rather than {@code ABORT_RATE}: counted as an
     * aborted transaction with the records attempted, and apart, failing the run.
     */
    private static void countErrorAbort(long attempted) {
        abortedTransactions.incrementAndGet();
        abortedRecords.addAndGet(attempted);
        errorAbortedTransactions.incrementAndGet();
    }

    /**
     * Sleep until {@code start + recordsSent / rps}. Called only at a transaction
     * boundary, immediately before {@code beginTransaction}, so no sleep lands
     * inside an open transaction (where it would inflate the commit latency and
     * the latency of the records already sent, and a faster client would sleep
     * longer and look slower). The deadline is derived from the cumulative count
     * (not "previous deadline + one transaction") so the rate stays exact for
     * any rps.
     */
    private static void paceTo(long startNs, long recordsSent, double rps) {
        long deadlineNs = startNs + (long) (recordsSent / rps * 1e9);
        long now = System.nanoTime();
        if (now < deadlineNs) {
            long sleepNs = deadlineNs - now;
            try {
                Thread.sleep(sleepNs / 1_000_000L, (int) (sleepNs % 1_000_000L));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * The first send in this transaction whose future has already failed (a
     * produce rejected before commit is attempted), or {@code null}. Only
     * completed futures are inspected, so this never blocks.
     */
    private static Exception firstSendFailure(List<Future<RecordMetadata>> futures) {
        for (Future<RecordMetadata> f : futures) {
            if (!f.isDone()) {
                continue;
            }
            try {
                f.get();
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                return cause instanceof Exception ? (Exception) cause : e;
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                return e;
            }
        }
        return null;
    }

    private static void abortQuietly(KafkaProducer<byte[], byte[]> producer) {
        try {
            retryOnTimeout("abort_transaction", producer::abortTransaction);
        } catch (Exception ae) {
            System.err.println("abort_transaction error: " + ae.getMessage());
        }
    }

    /**
     * A send was rejected inside the transaction: abort it (no offsets, no
     * commit), count it as an error-driven abort with the records attempted,
     * and fail the run. No latency or completion is recorded for its records.
     */
    private static void abortRejectedTransaction(KafkaProducer<byte[], byte[]> producer, int index,
                                                 Exception sendError, long attempted) {
        System.err.println("Producer " + index + ": produce rejected inside a transaction, aborting it: "
            + sendError.getMessage());
        abortQuietly(producer);
        countErrorAbort(attempted);
        workerFailed.set(true);
    }

    /**
     * Commit the transaction, retrying a timeout ({@link #retryOnTimeout}). On
     * an abortable error abort it and count an error-driven abort with the
     * records attempted (the worker continues; the run fails). A fatal error
     * (the {@code KafkaProducer} javadoc's fenced, out-of-order sequence and
     * authorization errors, or an unsupported version), or a timeout still
     * there after the retries, is rethrown and fails the worker: the producer
     * can then only be closed. Returns whether the commit succeeded.
     */
    private static boolean commitOrAbort(KafkaProducer<byte[], byte[]> producer, long attempted) {
        try {
            retryOnTimeout("commit_transaction", producer::commitTransaction);
            return true;
        } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException
                 | UnsupportedVersionException | TimeoutException e) {
            throw e;
        } catch (KafkaException e) {
            System.err.println("commit_transaction error: " + e.getMessage());
            abortQuietly(producer);
            countErrorAbort(attempted);
            return false;
        }
    }

    /**
     * Per-transaction abort latency = begin -> abort completes (symmetric with
     * commit latency; deterministic-abort path only).
     */
    private static void recordAbortLatency(TransactionalMetrics metrics, long beginNs, long abortNs) {
        long abortLatencyNs = abortNs - beginNs;
        metrics.abortLatency.addMeasurement(abortLatencyNs / 1e6);
        synchronized (HIST_LOCK) {
            abortLatencyHist[histBucket(abortLatencyNs)]++;
            totalAbortLatencyNs += abortLatencyNs;
            if (abortLatencyNs < minAbortLatencyNs) minAbortLatencyNs = abortLatencyNs;
            if (abortLatencyNs > maxAbortLatencyNs) maxAbortLatencyNs = abortLatencyNs;
        }
    }

    /**
     * Account a committed transaction: commit latency (begin -> commit
     * completes) and, per record, verification plus latency (send -> commit
     * completes). All stamps are {@link System#nanoTime()}.
     */
    private static void recordCommitted(TransactionalMetrics metrics, long beginNs, long commitNs,
                                        List<Future<RecordMetadata>> futures, long[] produceNs) {
        committedTransactions.incrementAndGet();

        long commitLatencyNs = commitNs - beginNs;
        metrics.transactions.addMeasurement(1);
        metrics.commitLatency.addMeasurement(commitLatencyNs / 1e6);
        synchronized (HIST_LOCK) {
            commitLatencyHist[histBucket(commitLatencyNs)]++;
            totalCommitLatencyNs += commitLatencyNs;
            if (commitLatencyNs < minCommitLatencyNs) minCommitLatencyNs = commitLatencyNs;
            if (commitLatencyNs > maxCommitLatencyNs) maxCommitLatencyNs = commitLatencyNs;
        }

        for (int r = 0; r < futures.size(); r++) {
            try {
                verifyRecordMetadata(futures.get(r).get());
            } catch (Exception e) {
                System.out.println("Produce call resulted in exception: " + e.getMessage());
            }
            completedMessages.incrementAndGet();
            long latencyNs = commitNs - produceNs[r];
            metrics.latency.addMeasurement(latencyNs / 1e6);
            metrics.messages.addMeasurement(1);
            metrics.bytes.addMeasurement(MESSAGE_SIZE);
            synchronized (HIST_LOCK) {
                latencyHist[histBucket(latencyNs)]++;
                totalLatencyNs += latencyNs;
                if (latencyNs < minLatencyNs) minLatencyNs = latencyNs;
                if (latencyNs > maxLatencyNs) maxLatencyNs = latencyNs;
            }
        }
    }

    /** Percentile bucket of a latency: floor(ns / 1 ms), clamped to the top (overflow) bucket. */
    private static int histBucket(long latencyNs) {
        return (int) Math.min(Math.max(latencyNs / 1_000_000L, 0), MAX_LATENCY_MS + 1);
    }

    /**
     * Consumer configuration for the EOS pipeline: byte-array deserializers, the
     * shared {@link #GROUP_ID}, {@code enable.auto.commit=false} (offsets flow
     * through the transaction), {@code isolation.level=read_committed} (canonical
     * EOS setting) and {@code max.poll.records} capped at
     * {@code RECORDS_PER_TRANSACTION}. SASL/security settings are carried over
     * from the producer configuration.
     */
    private static Properties consumerConfigFromEnv(Properties baseConf) {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, baseConf.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        // KIP-848: all consumers in the transactional perf
        // harnesses run on the new consumer group protocol, uniformly across
        // Rust / C / Java / Python. Requires a KIP-848-capable broker (Kafka 4.x)
        // and the modern kafka-clients (>= 3.7). "group.protocol" avoids a hard
        // dependency on the ConsumerConfig.GROUP_PROTOCOL_CONFIG constant name.
        c.put("group.protocol", "consumer");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Long.toString(RECORDS_PER_TRANSACTION));
        for (String k : new String[]{"security.protocol", "sasl.mechanism", "sasl.jaas.config"}) {
            if (baseConf.containsKey(k)) {
                c.put(k, baseConf.get(k));
            }
        }
        return c;
    }

    /**
     * Runs the warmup transactions on a producer of its own. Returns false when
     * the warmup failed, true when it completed or a signal cut it short (a
     * failure while terminating is not counted).
     */
    private static boolean runWarmup(Properties baseConf, List<KeyValue> generated) {
        System.out.println("Warming up for " + WARMUP_SECONDS + " seconds ...");
        Properties conf = new Properties();
        conf.putAll(baseConf);
        conf.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, TRANSACTIONAL_ID + "-warmup");
        conf.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        conf.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(conf)) {
            producer.initTransactions();
            long warmupEnd = System.nanoTime() + WARMUP_SECONDS * 1_000_000_000L;
            int i = 0;
            while (System.nanoTime() < warmupEnd && !terminating) {
                producer.beginTransaction();
                KeyValue m = generated.get(i % generated.size());
                Future<RecordMetadata> f = producer.send(new ProducerRecord<>(TOPIC_NAME, m.key, m.value));
                producer.commitTransaction();
                try {
                    verifyRecordMetadata(f.get());
                } catch (Exception e) {
                    System.out.println("Warmup failed due to message verification error: " + e.getMessage());
                    return terminating;
                }
                try {
                    Thread.sleep(100);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                i++;
            }
        } catch (Exception e) {
            System.out.println("Warmup failed: " + e.getMessage());
            return terminating;
        }
        // Warmup records are excluded from the measured statistics (the measured
        // interval markers are set after this returns); reset the verified count.
        verified.set(0);
        System.out.println("Warmup complete.");
        return true;
    }

    // Deterministic, evenly-spread abort selection (Bresenham). Per-producer
    // 0-based transaction index i; abort iff floor((i+1)*rate) > floor(i*rate).
    private static boolean shouldAbort(long txnIndex, double abortRate) {
        if (abortRate <= 0.0) {
            return false;
        }
        double i = (double) txnIndex;
        return Math.floor((i + 1.0) * abortRate) > Math.floor(i * abortRate);
    }

    // === Configuration =======================================================

    private static Properties configurationFromEnv() {
        Properties conf = new Properties();
        conf.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, envOr("BOOTSTRAP_SERVERS", "localhost:9092"));
        conf.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        conf.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        boolean useDefaults = "True".equals(System.getenv("USE_DEFAULTS"));
        if (!useDefaults) {
            conf.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "60000");

            long batchSizeBytes;
            if (System.getenv("BATCH_SIZE") != null) {
                batchSizeBytes = envLong("BATCH_SIZE", 1024) * 1024L;
            } else {
                batchSizeBytes = 1024L * 1024L;
            }
            conf.put(ProducerConfig.BATCH_SIZE_CONFIG, Long.toString(batchSizeBytes));

            long maxRequestSizeBytes;
            if (System.getenv("MAX_REQUEST_SIZE") != null) {
                maxRequestSizeBytes = envLong("MAX_REQUEST_SIZE", 0) * 1024L;
            } else {
                maxRequestSizeBytes = batchSizeBytes * 64L;
            }
            maxRequestSizeBytes = Math.min(maxRequestSizeBytes, 8L * 1024 * 1024);
            conf.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, Long.toString(maxRequestSizeBytes));

            conf.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, envOr("COMPRESSION_TYPE", "none"));

            if (System.getenv("MAX_IN_FLIGHT") != null) {
                conf.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, System.getenv("MAX_IN_FLIGHT"));
            }
            if (System.getenv("BUFFER_MEMORY") != null) {
                conf.put(ProducerConfig.BUFFER_MEMORY_CONFIG,
                    Long.toString(envLong("BUFFER_MEMORY", 32) * 1024L * 1024L));
            }
            conf.put(ProducerConfig.LINGER_MS_CONFIG, envOr("LINGER_MS", "5"));
            // The OS default (autotuned) rather than the client's 128 KiB, as librdkafka uses.
            conf.put(ProducerConfig.SEND_BUFFER_CONFIG, "-1");
        } else {
            System.out.println("USE_DEFAULTS: true (client defaults; tuning knobs omitted)");
        }

        // SASL
        String securityProtocol = System.getenv("SECURITY_PROTOCOL");
        String saslMechanism = System.getenv("SASL_MECHANISM");
        String username = System.getenv("SASL_USERNAME");
        String password = System.getenv("SASL_PASSWORD");
        boolean saslEnabled = securityProtocol != null
            && (securityProtocol.equals("SASL_PLAINTEXT") || securityProtocol.equals("SASL_SSL"))
            && saslMechanism != null && username != null && password != null;
        if (securityProtocol != null) {
            conf.put("security.protocol", securityProtocol);
        }
        if (saslEnabled) {
            conf.put("sasl.mechanism", saslMechanism);
            String loginModule = saslMechanism.startsWith("SCRAM")
                ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                : "org.apache.kafka.common.security.plain.PlainLoginModule";
            conf.put("sasl.jaas.config",
                loginModule + " required\n\tusername=\"" + username
                + "\"\n\tpassword=\"" + password + "\";");
        }
        return conf;
    }

    private static void printConfiguration(Properties conf) {
        System.out.println("Key size: " + KEY_SIZE + " bytes");
        System.out.println("Value size: " + VALUE_SIZE + " bytes");
        System.out.println("Records per transaction: " + RECORDS_PER_TRANSACTION);
        System.out.println("Abort rate: " + ABORT_RATE);
        System.out.println("Transactional producers: " + NUM_TRANSACTIONAL_PRODUCERS);
        System.out.println("Transactional id base: " + TRANSACTIONAL_ID);
        System.out.println("TXN_MODE: " + TXN_MODE);
        if (EOS_MODE) {
            System.out.println("Source topic: " + SOURCE_TOPIC);
            System.out.println("Consumer group id: " + GROUP_ID);
        }
        System.out.println("Verify: " + DO_VERIFY);
        System.out.println("enable.idempotence: true (forced for transactions)");
        System.out.println("Producer configuration:");
        for (Map.Entry<Object, Object> e : conf.entrySet()) {
            String k = e.getKey().toString();
            if (k.equals("sasl.jaas.config") || k.equals("sasl.password")) {
                System.out.println("  " + k + ": <hidden>");
            } else {
                System.out.println("  " + k + ": " + e.getValue());
            }
        }
    }

    // === Message generation ==================================================

    static class KeyValue {
        final byte[] key;
        final byte[] value;
        KeyValue(byte[] k, byte[] v) { this.key = k; this.value = v; }
    }

    private static List<KeyValue> generateMessages(int n, int keySize, int valueSize) {
        Random rng = new Random();
        int valueRandBytes = valueSize / 2;
        byte[] valueConst = new byte[valueSize - valueRandBytes];
        rng.nextBytes(valueConst);
        int keyRandBytes = keySize > 0 ? keySize / 2 : 0;
        byte[] keyConst = keySize > 0 ? new byte[keySize - keyRandBytes] : null;
        if (keyConst != null) rng.nextBytes(keyConst);

        List<KeyValue> result = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            byte[] key = null;
            if (keySize > 0) {
                key = new byte[keySize];
                System.arraycopy(keyConst, 0, key, 0, keyConst.length);
                byte[] r = new byte[keyRandBytes];
                rng.nextBytes(r);
                System.arraycopy(r, 0, key, keyConst.length, keyRandBytes);
            }
            byte[] value = new byte[valueSize];
            System.arraycopy(valueConst, 0, value, 0, valueConst.length);
            byte[] r = new byte[valueRandBytes];
            rng.nextBytes(r);
            System.arraycopy(r, 0, value, valueConst.length, valueRandBytes);
            result.add(new KeyValue(key, value));
        }
        return result;
    }

    private static void verifyRecordMetadata(RecordMetadata r) {
        if (!DO_VERIFY) {
            verified.incrementAndGet();
            return;
        }
        if (r.offset() >= 0 && r.partition() >= 0
            && r.topic().equals(TOPIC_NAME) && r.timestamp() >= 0) {
            verified.incrementAndGet();
        }
    }

    /**
     * Delete the topic (ignoring "does not exist"), wait 10s, re-create it, wait
     * 10s — using the Java AdminClient. Identical to {@link
     * ProducerPerformanceTest}. Partition count and replication factor use the
     * broker default unless {@code partitions} &gt; 0.
     */
    private static void recreateTopic(Properties producerConf, String topic, int partitions)
            throws InterruptedException {
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            producerConf.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
        for (String k : new String[]{"security.protocol", "sasl.mechanism", "sasl.jaas.config"}) {
            if (producerConf.containsKey(k)) adminProps.put(k, producerConf.get(k));
        }
        try (Admin admin = Admin.create(adminProps)) {
            System.out.println(">>> CREATE_TOPIC: deleting topic '" + topic + "' (ignored if absent) ...");
            try {
                admin.deleteTopics(Collections.singletonList(topic)).all().get();
                System.out.println(">>> deleted '" + topic + "'");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                    System.out.println(">>> '" + topic + "' did not exist (ok)");
                } else {
                    throw new RuntimeException(e);
                }
            }
            System.out.println(">>> waiting 10s after delete ...");
            Thread.sleep(10_000);

            String pdesc = partitions > 0 ? String.valueOf(partitions) : "broker-default";
            System.out.println(">>> CREATE_TOPIC: creating topic '" + topic
                + "' (partitions=" + pdesc + ", rf=broker-default) ...");
            NewTopic newTopic = new NewTopic(topic,
                partitions > 0 ? Optional.of(partitions) : Optional.<Integer>empty(),
                Optional.<Short>empty());
            try {
                admin.createTopics(Collections.singletonList(newTopic)).all().get();
                System.out.println(">>> created '" + topic + "'");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    System.out.println(">>> '" + topic + "' already exists (ok)");
                } else {
                    throw new RuntimeException(e);
                }
            }
            System.out.println(">>> waiting 10s after create ...");
            Thread.sleep(10_000);
        }
    }

    // === EOS source seeding — canonical KAFKA_BIN path =======================

    /**
     * Records to seed into {@code SOURCE_TOPIC}. Sized to outlast the whole
     * measured window so the EOS consumer is never starved: an explicit
     * {@code SEED_COUNT} wins; else the run's own message bound
     * ({@code NUM_MESSAGES}); else a rate*window estimate where the rate is
     * {@code SEED_THROUGHPUT} (when positive) or a generous default
     * (125000 msg/s, matching the consumer-perf {@code THROUGHPUT} default).
     */
    private static long seedRecordCount() {
        if (SEED_COUNT > 0) {
            return SEED_COUNT;
        }
        if (NUM_MESSAGES > 0) {
            return NUM_MESSAGES;
        }
        long rate = SEED_THROUGHPUT > 0 ? SEED_THROUGHPUT : 125_000L;
        long n = rate * (TEST_DURATION_SECONDS + 30);
        return n > 0 ? n : 1;
    }

    /**
     * Seed {@code SOURCE_TOPIC} by spawning Kafka's standard
     * {@code kafka-producer-perf-test.sh} (a plain Java producer) from
     * {@code KAFKA_BIN} — the SAME mechanism the consumer-perf harnesses use to
     * generate their input load (see {@code rust/consumer-perf/src/main.rs}
     * {@code spawn_producer} and
     * {@code python/test/performance/consumer_performance_test.py}). This
     * is the canonical, cross-language-identical EOS seeding path. Seed-then-run:
     * spawn, then {@code waitFor()} so the source is fully populated before the
     * measured clock starts. SASL/security is forwarded through a
     * {@code --producer.config} Java properties file (reusing the security keys
     * already resolved into {@code baseConf}), exactly as the consumer-perf
     * harness does — {@code --producer-props} cannot carry
     * {@code sasl.jaas.config} (its value contains multiple {@code =}).
     */
    private static void spawnSeedProducer(Properties baseConf, long seedCount)
            throws IOException, InterruptedException {
        String bin = KAFKA_BIN + "/kafka-producer-perf-test.sh";
        int recordSize = Math.max(1, MESSAGE_SIZE);

        // Java .properties file: bootstrap + acks + any security keys from
        // baseConf. Passed via --producer.config (bootstrap comes from the file,
        // exactly like the Python consumer-perf spawn_producer). It holds the
        // SASL secret, so it is created owner-only (0600) from the start —
        // never world-readable, not even before a chmod — and removed both in
        // the finally below and, via deleteOnExit, when the JVM is stopped by
        // SIGINT / SIGTERM while the seeder runs.
        Path props = Files.createTempFile("txn_perf_seed_", ".properties",
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        props.toFile().deleteOnExit();
        try {
            try (BufferedWriter w = Files.newBufferedWriter(props, StandardCharsets.UTF_8)) {
                w.write("bootstrap.servers=" + baseConf.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG) + "\n");
                w.write("acks=1\n");
                for (String k : new String[]{"security.protocol", "sasl.mechanism", "sasl.jaas.config"}) {
                    if (baseConf.containsKey(k)) {
                        // One logical .properties line: collapse the cosmetic
                        // whitespace in the jaas value to single spaces.
                        String v = baseConf.get(k).toString().replaceAll("\\s+", " ");
                        w.write(k + "=" + v + "\n");
                    }
                }
            }

            File log = new File(System.getProperty("java.io.tmpdir"),
                "txn_perf_seed_" + ProcessHandle.current().pid() + ".log");
            System.out.println(">>> Seeding source topic '" + SOURCE_TOPIC + "' via " + bin
                + ": throughput=" + SEED_THROUGHPUT + " ("
                + (SEED_THROUGHPUT < 0 ? "PEAK/unbounded" : "fixed msg/s") + "), "
                + recordSize + " bytes, " + seedCount + " records");

            List<String> cmd = new ArrayList<>();
            cmd.add(bin);
            cmd.add("--topic");
            cmd.add(SOURCE_TOPIC);
            cmd.add("--num-records");
            cmd.add(Long.toString(seedCount));
            cmd.add("--record-size");
            cmd.add(Integer.toString(recordSize));
            cmd.add("--throughput");
            cmd.add(Long.toString(SEED_THROUGHPUT));
            cmd.add("--producer.config");
            cmd.add(props.toAbsolutePath().toString());
            Process p = new ProcessBuilder(cmd)
                .redirectOutput(ProcessBuilder.Redirect.to(log))
                .redirectErrorStream(true)
                .start();
            int rc = p.waitFor();
            if (rc == 0) {
                System.out.println("    source seeding complete (" + seedCount
                    + " records; log: " + log + ")");
            } else {
                System.err.println("    WARN: seed producer exited with " + rc + " (see " + log
                    + "); continuing — the EOS consumer will warn if starved");
            }
        } finally {
            Files.deleteIfExists(props);  // holds credentials
        }
    }

    // === Utility helpers =====================================================

    /** p-th percentile (0..1) latency in ms from the histogram (matches C/Rust). */
    private static long percentileFromHist(long[] hist, double p) {
        long total = 0;
        for (long c : hist) total += c;
        if (total == 0) return 0;
        long target = (long) Math.ceil(total * p);
        long cum = 0;
        for (int i = 0; i < hist.length; i++) {
            cum += hist[i];
            if (cum >= target) return i;
        }
        return hist.length - 1;
    }

    /**
     * On SIGINT / SIGTERM the JVM runs its shutdown hooks and halts as soon as
     * they return, so the hook sets {@code terminating} and then waits (at most
     * {@link #SHUTDOWN_WAIT_SECONDS}) for the main thread to stop the workers and
     * write results.json, as the Python harness's signal handler lets it. The
     * JVM still exits with the signal's status.
     */
    private static void installSignalHandler() {
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            terminating = true;
            long deadlineNs = System.nanoTime() + SHUTDOWN_WAIT_SECONDS * 1_000_000_000L;
            try {
                while (!MAIN_DONE.await(100, TimeUnit.MILLISECONDS)
                        && main.isAlive() && System.nanoTime() < deadlineNs) {
                    // main is finishing the run (not alive: it died of an exception)
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }, "shutdown-wait"));
    }

    /**
     * {@link System#exit}, first releasing a shutdown hook that waits for main:
     * exit() blocks while hooks run, so the hook must not wait for it.
     */
    private static void exit(int status) {
        MAIN_DONE.countDown();
        System.exit(status);
    }

    private static String envOr(String key, String defaultValue) {
        String v = System.getenv(key);
        return v == null ? defaultValue : v;
    }
    // A value that does not parse fails the run naming the variable, rather
    // than silently running with the default (LIMIT_RPS=10k is not unlimited).
    private static int envInt(String key, int defaultValue) {
        String v = System.getenv(key);
        if (v == null) return defaultValue;
        try { return Integer.parseInt(v.trim()); } catch (NumberFormatException e) { throw invalidEnv(key, v, "an integer"); }
    }
    private static long envLong(String key, long defaultValue) {
        String v = System.getenv(key);
        if (v == null) return defaultValue;
        try { return Long.parseLong(v.trim()); } catch (NumberFormatException e) { throw invalidEnv(key, v, "an integer"); }
    }
    private static double envDouble(String key, double defaultValue) {
        String v = System.getenv(key);
        if (v == null) return defaultValue;
        try { return Double.parseDouble(v.trim()); } catch (NumberFormatException e) { throw invalidEnv(key, v, "a number"); }
    }
    private static IllegalArgumentException invalidEnv(String key, String value, String expected) {
        return new IllegalArgumentException("Invalid " + key + "='" + value + "': expected " + expected);
    }
    private static boolean envBool(String key, boolean defaultValue) {
        String v = System.getenv(key);
        return v == null ? defaultValue : v.equalsIgnoreCase("true") || v.equals("True");
    }
}
