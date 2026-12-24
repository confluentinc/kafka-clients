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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.agent.ByteBuddyAgent;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.storage.internals.log.LazyIndex;
import org.apache.kafka.storage.internals.log.OffsetIndex;
import org.apache.kafka.storage.internals.log.SnapshotFile;
import org.apache.kafka.storage.internals.log.TransactionIndex;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/** A directory that is not empty stands in for a file another process holds: no OS moves over it or deletes it. */
class WindowsFileRetryTest {

    @TempDir
    Path directory;

    @BeforeAll
    static void install() {
        WindowsFileRetry.install(ByteBuddyAgent.install());
    }

    @Test
    void movesOnceTheTargetIsReleased() throws Exception {
        Path source = Files.writeString(directory.resolve("state.tmp"), "new");
        Path target = Files.createDirectory(directory.resolve("state"));
        Path holder = Files.createFile(target.resolve("holder"));

        CompletableFuture<Void> released = deleteSoon(holder);
        Utils.atomicMoveWithFallback(source, target);

        released.join();
        assertEquals("new", Files.readString(target));
        assertFalse(Files.exists(source));
    }

    @Test
    void deletesOnceTheFileIsReleased() throws Exception {
        Path file = directory.resolve("file");
        // Each opens the file where it must, before the held one takes its place.
        for (Opened opened : List.<Opened>of(
                path -> () -> Utils.delete(path.toFile()),
                path -> FileRecords.open(path.toFile())::deleteIfExists,
                path -> new OffsetIndex(path.toFile(), 0, 80)::deleteIfExists,
                path -> LazyIndex.forOffset(path.toFile(), 0, 80)::deleteIfExists,
                path -> new TransactionIndex(0, path.toFile())::deleteIfExists,
                path -> new SnapshotFile(path.toFile(), 0)::deleteIfExists)) {
            Executable delete = opened.open(file);
            Files.deleteIfExists(file);
            Files.createDirectory(file);
            Path holder = Files.createFile(file.resolve("holder"));

            // Utils.delete empties a directory itself, so its retry is only seen to be harmless.
            CompletableFuture<Void> released = deleteSoon(holder);
            assertDoesNotThrow(delete);
            released.join();
            assertFalse(Files.exists(file));
        }
    }

    @Test
    void givesUpOnAFileThatStaysHeld() throws Exception {
        Path file = Files.createDirectory(directory.resolve("00000000000000000000.snapshot"));
        Files.createFile(file.resolve("holder"));
        long start = System.nanoTime();
        assertThrows(DirectoryNotEmptyException.class, () -> new SnapshotFile(file.toFile(), 0).deleteIfExists());
        long seconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
        assertTrue(seconds >= 5 && seconds < 10, "gave up after " + seconds + " s");
    }

    @Test
    void failsAtOnceWithoutASource() {
        long start = System.nanoTime();
        assertThrows(NoSuchFileException.class, () ->
                Utils.atomicMoveWithFallback(directory.resolve("missing"), directory.resolve("state")));
        assertFalse(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) >= 2);
    }

    private interface Opened {
        Executable open(Path file) throws Exception;
    }

    private static CompletableFuture<Void> deleteSoon(Path file) {
        return CompletableFuture.runAsync(() -> {
            try {
                Files.deleteIfExists(file);
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        }, CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS));
    }
}
