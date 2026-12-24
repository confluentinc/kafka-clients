// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.confluent.kafka.testserver.cluster;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import net.bytebuddy.agent.ByteBuddyAgent;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.storage.log.FetchIsolation;
import org.apache.kafka.server.util.KafkaScheduler;
import org.apache.kafka.storage.internals.log.LogConfig;
import org.apache.kafka.storage.internals.log.LogDirFailureChannel;
import org.apache.kafka.storage.internals.log.ProducerStateManagerConfig;
import org.apache.kafka.storage.internals.log.UnifiedLog;
import org.apache.kafka.storage.log.metrics.BrokerTopicStats;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Runs the change made for Windows on any OS: it closes the files of a log wherever it is installed. */
class WindowsLogRenameTest {

    private static final int RENAMES = 300;

    @TempDir
    Path disk;

    private final LogDirFailureChannel failures = new LogDirFailureChannel(1);
    private final KafkaScheduler scheduler = new KafkaScheduler(1);
    private final BrokerTopicStats stats = new BrokerTopicStats();

    @BeforeAll
    static void install() {
        WindowsLogRename.install(ByteBuddyAgent.install());
    }

    @BeforeEach
    void startScheduler() {
        scheduler.startup();
    }

    @AfterEach
    void stopScheduler() throws InterruptedException {
        scheduler.shutdown();
        stats.close();
    }

    @Test
    void aReadDuringTheRenameLeavesTheDiskOnline() throws Exception {
        for (int i = 0; i < RENAMES; i++) {
            TopicPartition partition = new TopicPartition("topic", i);
            UnifiedLog log = createLog(partition);
            CountDownLatch reading = new CountDownLatch(1);
            AtomicBoolean renamed = new AtomicBoolean();
            CompletableFuture<Void> reader = CompletableFuture.runAsync(() -> {
                while (!renamed.get()) {
                    try {
                        log.read(0, 1024, FetchIsolation.LOG_END, true);
                    } catch (KafkaStorageException e) {
                        // What the broker answers to the fetch, which is then sent again.
                        break;
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    } finally {
                        reading.countDown();
                    }
                }
            });

            reading.await();
            log.renameDir(UnifiedLog.logDeleteDirName(partition), false);
            renamed.set(true);
            reader.join();

            assertFalse(failures.hasOfflineLogDir(disk.toString()), "the disk is offline after " + i + " renames");
            log.delete();
        }
    }

    @Test
    void aFlushAfterTheRenameLeavesTheDiskOnline() throws Exception {
        TopicPartition partition = new TopicPartition("topic", 0);
        UnifiedLog log = createLog(partition);
        log.renameDir(UnifiedLog.logDeleteDirName(partition), false);

        // Kafka flushes a rolled segment from its scheduler, which can run after the rename.
        assertThrows(KafkaStorageException.class, () -> log.flush(true));

        assertFalse(failures.hasOfflineLogDir(disk.toString()));
        log.delete();
    }

    private UnifiedLog createLog(TopicPartition partition) throws Exception {
        UnifiedLog log = UnifiedLog.create(
                Files.createDirectory(disk.resolve(partition.toString())).toFile(), new LogConfig(Map.of()), 0, 0,
                scheduler, stats, Time.SYSTEM, 60_000, new ProducerStateManagerConfig(60_000, false), 60_000,
                failures, true, Optional.of(Uuid.randomUuid()));
        for (int i = 0; i < 20; i++) {
            log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE, new SimpleRecord("value".getBytes())), 0);
        }
        return log;
    }
}
