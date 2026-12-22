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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.agent.ByteBuddyAgent;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A directory that is not empty stands in for a file another process holds: no OS moves over it. */
class WindowsFileMoveTest {

    @TempDir
    Path directory;

    @BeforeAll
    static void install() {
        WindowsFileMove.install(ByteBuddyAgent.install());
    }

    @Test
    void movesOnceTheTargetIsReleased() throws Exception {
        Path source = Files.writeString(directory.resolve("state.tmp"), "new");
        Path target = Files.createDirectory(directory.resolve("state"));
        Path holder = Files.createFile(target.resolve("holder"));

        CompletableFuture<Void> released = CompletableFuture.runAsync(() -> {
            try {
                Files.delete(holder);
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        }, CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS));
        Utils.atomicMoveWithFallback(source, target);

        released.join();
        assertEquals("new", Files.readString(target));
        assertFalse(Files.exists(source));
    }

    @Test
    void failsAtOnceWithoutASource() {
        long start = System.nanoTime();
        assertThrows(NoSuchFileException.class, () ->
                Utils.atomicMoveWithFallback(directory.resolve("missing"), directory.resolve("state")));
        assertFalse(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) >= 2);
    }
}
